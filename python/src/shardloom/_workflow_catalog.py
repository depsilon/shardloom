# SPDX-License-Identifier: Apache-2.0
"""Static workflow, route, and surface declarations loaded on capability lookup."""

from __future__ import annotations

from typing import Sequence

from ._context_routes import (
    ETLWorkflowCapabilityRow,
    FrontDoorParityRow,
    FrontDoorSemanticSurfaceRow,
    LocalVortexPrimitiveRouteRow,
    PUBLIC_ROUTE_REUSE_MATRIX_SPINE,
    UserRouteCapabilityRow,
    UserSurfaceGraduationRow,
    _ALL_USER_FRONT_DOORS,
)


def _graduation_row(
    row_id: str,
    surface_kind: str,
    surface: str,
    graduation_posture: str,
    support_state: str,
    *,
    cli_commands: Sequence[str] = (),
    context_methods: Sequence[str] = (),
    client_methods: Sequence[str] = (),
    runtime_route: str,
    promotion_criteria: str,
    evidence_refs: Sequence[str],
    claim_boundary: str,
) -> UserSurfaceGraduationRow:
    return UserSurfaceGraduationRow(
        row_id=row_id,
        surface_kind=surface_kind,
        surface=surface,
        graduation_posture=graduation_posture,
        support_state=support_state,
        cli_commands=tuple(cli_commands),
        context_methods=tuple(context_methods),
        client_methods=tuple(client_methods),
        runtime_route=runtime_route,
        promotion_criteria=promotion_criteria,
        evidence_refs=tuple(evidence_refs),
        claim_boundary=claim_boundary,
    )


def _front_door_row(
    row_id: str,
    workflow: str,
    support_status: str,
    *,
    runtime_gap_status: str | None = None,
    sql_surface: str,
    python_surface: str,
    dataframe_surface: str,
    shared_runtime_path: str,
    parity_status: str,
    performance_equivalence_status: str,
    required_evidence: Sequence[str],
    runtime_execution: bool = False,
    data_read: bool = False,
    write_io: bool = False,
    materialization_required: bool = False,
    blocker_id: str | None = None,
    claim_boundary: str,
) -> FrontDoorParityRow:
    return FrontDoorParityRow(
        row_id=row_id,
        workflow=workflow,
        support_status=support_status,
        runtime_gap_status=(
            runtime_gap_status
            if runtime_gap_status is not None
            else "admitted_scope"
        ),
        sql_surface=sql_surface,
        python_surface=python_surface,
        dataframe_surface=dataframe_surface,
        shared_runtime_path=shared_runtime_path,
        parity_status=parity_status,
        performance_equivalence_status=performance_equivalence_status,
        runtime_execution=runtime_execution,
        data_read=data_read,
        write_io=write_io,
        materialization_required=materialization_required,
        fallback_attempted=False,
        external_engine_invoked=False,
        blocker_id=blocker_id,
        required_evidence=tuple(required_evidence),
        claim_boundary=claim_boundary,
    )


def _semantic_surface_row(
    row_id: str,
    surface: str,
    semantic_family: str,
    admitted_scope: str,
    unsupported_scope: str,
    *,
    required_evidence: Sequence[str],
    claim_boundary: str,
) -> FrontDoorSemanticSurfaceRow:
    return FrontDoorSemanticSurfaceRow(
        row_id=row_id,
        surface=surface,
        semantic_family=semantic_family,
        admitted_scope=admitted_scope,
        unsupported_scope=unsupported_scope,
        deterministic_blockers=True,
        fallback_attempted=False,
        external_engine_invoked=False,
        required_evidence=tuple(required_evidence),
        claim_boundary=claim_boundary,
    )


def _user_route(
    route_id: str,
    route_display_name: str,
    input_family: str,
    *,
    input_examples: Sequence[str],
    front_doors: Sequence[str],
    desired_outputs: Sequence[str],
    recommended_user_surface: str,
    start_state: str,
    vortex_normalization_point: str,
    source_route: str,
    preparation_route: str,
    execution_mode: str,
    execution_route: str,
    output_route: str,
    evidence_route: str,
    materialization_decode_boundary: str,
    route_runtime_status: str,
    route_comparable_to_external_end_to_end: bool,
    owner: str,
    required_evidence: Sequence[str],
    claim_boundary: str,
    blocker_id: str | None = None,
    claim_gate_status: str = "not_claim_grade",
    performance_claim_allowed: bool = False,
    production_claim_allowed: bool = False,
    spark_replacement_claim_allowed: bool = False,
) -> UserRouteCapabilityRow:
    return UserRouteCapabilityRow(
        route_id=route_id,
        route_display_name=route_display_name,
        input_family=input_family,
        input_examples=tuple(input_examples),
        front_doors=tuple(front_doors),
        desired_outputs=tuple(desired_outputs),
        recommended_user_surface=recommended_user_surface,
        start_state=start_state,
        vortex_normalization_point=vortex_normalization_point,
        source_route=source_route,
        preparation_route=preparation_route,
        execution_mode=execution_mode,
        execution_route=execution_route,
        output_route=output_route,
        evidence_route=evidence_route,
        materialization_decode_boundary=materialization_decode_boundary,
        nearest_runnable_route="native_vortex_query",
        required_feature_gate="release-user-surfaces",
        runtime_blocker_code=blocker_id or "none",
        route_runtime_status=route_runtime_status,
        route_comparable_to_external_end_to_end=route_comparable_to_external_end_to_end,
        fallback_attempted=False,
        external_engine_invoked=False,
        blocker_id=blocker_id,
        owner=owner,
        required_evidence=tuple(required_evidence),
        claim_gate_status=claim_gate_status,
        performance_claim_allowed=performance_claim_allowed,
        production_claim_allowed=production_claim_allowed,
        spark_replacement_claim_allowed=spark_replacement_claim_allowed,
        claim_boundary=claim_boundary,
    )


def _local_vortex_primitive_route(
    route_id: str,
    primitive: str,
    *,
    sql_surface: str,
    python_surface: str,
    dataframe_surface: str,
    context_surface: str,
    session_surface: str,
    cli_command: str,
    cli_args_template: str,
    supports_source_order_limit: bool = False,
    required_evidence: Sequence[str],
) -> LocalVortexPrimitiveRouteRow:
    return LocalVortexPrimitiveRouteRow(
        route_id=route_id,
        primitive=primitive,
        sql_surface=sql_surface,
        python_surface=python_surface,
        dataframe_surface=dataframe_surface,
        context_surface=context_surface,
        session_surface=session_surface,
        cli_command=cli_command,
        cli_args_template=cli_args_template,
        start_state="native_vortex_file",
        vortex_normalization_point="native_vortex_boundary",
        execution_mode="native_vortex",
        output_route="machine-readable primitive report and bounded scoped collect output",
        evidence_route="local primitive command envelope, execution certificate, Native I/O, no-fallback evidence",
        materialization_decode_boundary="primitive report boundary; decoded rows only when the bounded collect surface explicitly asks for them",
        supports_source_order_limit=supports_source_order_limit,
        route_runtime_status="global_runtime_supported",
        fallback_attempted=False,
        external_engine_invoked=False,
        required_evidence=tuple(required_evidence),
        claim_gate_status="not_claim_grade",
        claim_boundary=_LOCAL_VORTEX_PRIMITIVE_RUNTIME_BOUNDARY,
    )
_LOCAL_VORTEX_PRIMITIVE_RUNTIME_BOUNDARY = (
    "Scoped local Vortex primitive runtime only: SQL COUNT/project/filter/filter-project forms "
    "over a single local .vortex source and read_vortex(...).count(), filter(...).count(), "
    "select(...).collect(), filter(...).collect(), and filter(...).select(...).limit(...).collect() "
    "lower to ShardLoom's explicit Vortex local primitive commands backed by upstream Vortex "
    "scan/read APIs. This is not decoded row materialization, broad SQL Vortex parity, "
    "read-transform-write parity, object-store/table runtime, external engine fallback, or a "
    "performance-equivalence claim."
)


LOCAL_VORTEX_PRIMITIVE_ROUTE_ROWS: tuple[LocalVortexPrimitiveRouteRow, ...] = (
    _local_vortex_primitive_route(
        "vortex_count_all",
        "count_all",
        sql_surface="ctx.sql(\"SELECT COUNT(*) FROM 'orders.vortex'\").collect()",
        python_surface="read_vortex('orders.vortex').count()",
        dataframe_surface="read_vortex('orders.vortex').count()",
        context_surface="ctx.read_vortex('orders.vortex').count()",
        session_surface="session.read_vortex('orders.vortex').count()",
        cli_command="vortex-run",
        cli_args_template="vortex-run <dataset.vortex> count <memory_gb> <max_parallelism> --format json",
        required_evidence=("vortex_run_count", "execution_certificate", "native_io_certificate"),
    ),
    _local_vortex_primitive_route(
        "vortex_count_where",
        "count_where",
        sql_surface=(
            "ctx.sql(\"SELECT COUNT(*) FROM 'orders.vortex' WHERE value >= 3\").collect()"
        ),
        python_surface="read_vortex('orders.vortex').filter('gte:value:3').count()",
        dataframe_surface="read_vortex('orders.vortex').filter('gte:value:3').count()",
        context_surface="ctx.read_vortex('orders.vortex').filter('gte:value:3').count()",
        session_surface="session.read_vortex('orders.vortex').filter('gte:value:3').count()",
        cli_command="vortex-count-where",
        cli_args_template=(
            "vortex-count-where <dataset.vortex> <tiny-predicate> --execute-local-primitive "
            "<memory_gb> <max_parallelism> --format json"
        ),
        required_evidence=(
            "vortex_count_where",
            "filtered_count_local_execution",
            "execution_certificate",
            "native_io_certificate",
        ),
    ),
    _local_vortex_primitive_route(
        "vortex_filter_collect",
        "filter_predicate",
        sql_surface="ctx.sql(\"SELECT * FROM 'orders.vortex' WHERE value >= 3\").collect()",
        python_surface="read_vortex('orders.vortex').filter('gte:value:3').collect()",
        dataframe_surface="read_vortex('orders.vortex').filter('gte:value:3').collect()",
        context_surface="ctx.read_vortex('orders.vortex').filter('gte:value:3').collect()",
        session_surface="session.read_vortex('orders.vortex').filter('gte:value:3').collect()",
        cli_command="vortex-filter",
        cli_args_template=(
            "vortex-filter <dataset.vortex> <tiny-predicate> --execute-local-primitive "
            "<memory_gb> <max_parallelism> --format json"
        ),
        required_evidence=(
            "vortex_filter",
            "filter_local_execution",
            "execution_certificate",
            "native_io_certificate",
        ),
    ),
    _local_vortex_primitive_route(
        "vortex_filter_limit_collect",
        "filter_predicate_source_order_limit",
        sql_surface=(
            "ctx.sql(\"SELECT * FROM 'orders.vortex' WHERE value >= 3 LIMIT 5\").collect()"
        ),
        python_surface="read_vortex('orders.vortex').filter('gte:value:3').limit(5).collect()",
        dataframe_surface=(
            "read_vortex('orders.vortex').filter('gte:value:3').limit(5).collect()"
        ),
        context_surface="ctx.read_vortex('orders.vortex').filter('gte:value:3').limit(5).collect()",
        session_surface=(
            "session.read_vortex('orders.vortex').filter('gte:value:3').limit(5).collect()"
        ),
        cli_command="vortex-filter",
        cli_args_template=(
            "vortex-filter <dataset.vortex> <tiny-predicate> --limit <n> "
            "--execute-local-primitive <memory_gb> <max_parallelism> --format json"
        ),
        supports_source_order_limit=True,
        required_evidence=(
            "vortex_filter_limit",
            "filter_local_execution",
            "source_order_limit",
            "execution_certificate",
            "native_io_certificate",
        ),
    ),
    _local_vortex_primitive_route(
        "vortex_project_collect",
        "project_columns",
        sql_surface="ctx.sql(\"SELECT metric FROM 'orders.vortex'\").collect()",
        python_surface="read_vortex('orders.vortex').select('metric').collect()",
        dataframe_surface="read_vortex('orders.vortex').select('metric').collect()",
        context_surface="ctx.read_vortex('orders.vortex').select('metric').collect()",
        session_surface="session.read_vortex('orders.vortex').select('metric').collect()",
        cli_command="vortex-project",
        cli_args_template=(
            "vortex-project <dataset.vortex> <columns> --execute-local-primitive "
            "<memory_gb> <max_parallelism> --format json"
        ),
        required_evidence=(
            "vortex_project",
            "project_local_execution",
            "execution_certificate",
            "native_io_certificate",
        ),
    ),
    _local_vortex_primitive_route(
        "vortex_project_limit_collect",
        "project_columns_source_order_limit",
        sql_surface="ctx.sql(\"SELECT metric FROM 'orders.vortex' LIMIT 5\").collect()",
        python_surface="read_vortex('orders.vortex').select('metric').limit(5).collect()",
        dataframe_surface="read_vortex('orders.vortex').select('metric').limit(5).collect()",
        context_surface="ctx.read_vortex('orders.vortex').select('metric').limit(5).collect()",
        session_surface="session.read_vortex('orders.vortex').select('metric').limit(5).collect()",
        cli_command="vortex-project",
        cli_args_template=(
            "vortex-project <dataset.vortex> <columns> --limit <n> --execute-local-primitive "
            "<memory_gb> <max_parallelism> --format json"
        ),
        supports_source_order_limit=True,
        required_evidence=(
            "vortex_project_limit",
            "project_local_execution",
            "source_order_limit",
            "execution_certificate",
            "native_io_certificate",
        ),
    ),
    _local_vortex_primitive_route(
        "vortex_select_star_limit_collect",
        "select_star_source_order_limit",
        sql_surface="ctx.sql(\"SELECT * FROM 'orders.vortex' LIMIT 5\").collect()",
        python_surface="read_vortex('orders.vortex').select('*').limit(5).collect()",
        dataframe_surface="read_vortex('orders.vortex').select('*').limit(5).collect()",
        context_surface="ctx.read_vortex('orders.vortex').select('*').limit(5).collect()",
        session_surface="session.read_vortex('orders.vortex').select('*').limit(5).collect()",
        cli_command="vortex-project",
        cli_args_template=(
            "vortex-project <dataset.vortex> '*' --limit <n> --execute-local-primitive "
            "<memory_gb> <max_parallelism> --format json"
        ),
        supports_source_order_limit=True,
        required_evidence=(
            "vortex_project_star_limit",
            "project_local_execution",
            "source_order_limit",
            "execution_certificate",
            "native_io_certificate",
        ),
    ),
    _local_vortex_primitive_route(
        "vortex_tail_collect",
        "tail_rows",
        sql_surface="not_applicable_sql_tail_function",
        python_surface="read_vortex('orders.vortex').select('metric').tail(5).collect()",
        dataframe_surface="read_vortex('orders.vortex').select('metric').tail(5).collect()",
        context_surface="ctx.read_vortex('orders.vortex').select('metric').tail(5).collect()",
        session_surface="session.read_vortex('orders.vortex').select('metric').tail(5).collect()",
        cli_command="public-workflow run",
        cli_args_template=(
            "run dataframe --input <dataset.vortex> --input-format vortex --request collect "
            "--execution-policy native_vortex --vortex-primitive tail --vortex-columns <columns> "
            "--vortex-source-order-limit <n> --format json"
        ),
        supports_source_order_limit=True,
        required_evidence=(
            "vortex_tail",
            "source_order_tail",
            "explicit_decode_materialization_boundary",
            "execution_certificate",
            "native_io_certificate",
        ),
    ),
    _local_vortex_primitive_route(
        "vortex_sample_collect",
        "sample_rows",
        sql_surface="not_applicable_sql_sample_function",
        python_surface="read_vortex('orders.vortex').filter('gte:value:3').select('metric').sample(n=5, seed=7).collect(); sample(frac=0.5, random_state=7)",
        dataframe_surface=(
            "read_vortex('orders.vortex').filter('gte:value:3').select('metric').sample(n=5, seed=7).collect(); sample(frac=0.5, random_state=7)"
        ),
        context_surface=(
            "ctx.read_vortex('orders.vortex').filter('gte:value:3').select('metric').sample(n=5, seed=7).collect(); sample(frac=0.5, random_state=7)"
        ),
        session_surface=(
            "session.read_vortex('orders.vortex').filter('gte:value:3').select('metric').sample(n=5, seed=7).collect(); sample(frac=0.5, random_state=7)"
        ),
        cli_command="public-workflow run",
        cli_args_template=(
            "run dataframe --input <dataset.vortex> --input-format vortex --request collect "
            "--execution-policy native_vortex --vortex-primitive sample --vortex-columns <columns> "
            "--vortex-predicate <tiny-predicate> "
            "(--vortex-source-order-limit <n>|--vortex-sample-fraction <fraction>) "
            "--vortex-sample-seed <seed> --format json"
        ),
        supports_source_order_limit=True,
        required_evidence=(
            "vortex_sample",
            "deterministic_seed_policy",
            "bounded_result_contract",
            "explicit_decode_materialization_boundary",
            "execution_certificate",
            "native_io_certificate",
        ),
    ),
    _local_vortex_primitive_route(
        "vortex_filter_project_collect",
        "filter_and_project",
        sql_surface=(
            "ctx.sql(\"SELECT metric FROM 'orders.vortex' WHERE value >= 3\").collect()"
        ),
        python_surface="read_vortex('orders.vortex').filter('gte:value:3').select('metric').collect()",
        dataframe_surface=(
            "read_vortex('orders.vortex').filter('gte:value:3').select('metric').collect()"
        ),
        context_surface=(
            "ctx.read_vortex('orders.vortex').filter('gte:value:3').select('metric').collect()"
        ),
        session_surface=(
            "session.read_vortex('orders.vortex').filter('gte:value:3').select('metric').collect()"
        ),
        cli_command="vortex-filter-project",
        cli_args_template=(
            "vortex-filter-project <dataset.vortex> <tiny-predicate> <columns> "
            "--execute-local-primitive <memory_gb> <max_parallelism> --format json"
        ),
        required_evidence=(
            "vortex_filter_project",
            "filter_project_local_execution",
            "execution_certificate",
            "native_io_certificate",
        ),
    ),
    _local_vortex_primitive_route(
        "vortex_filter_project_limit_collect",
        "filter_and_project_source_order_limit",
        sql_surface=(
            "ctx.sql(\"SELECT metric FROM 'orders.vortex' WHERE value >= 3 LIMIT 5\").collect()"
        ),
        python_surface=(
            "read_vortex('orders.vortex').filter('gte:value:3').select('metric').limit(5).collect()"
        ),
        dataframe_surface=(
            "read_vortex('orders.vortex').filter('gte:value:3').select('metric').limit(5).collect()"
        ),
        context_surface=(
            "ctx.read_vortex('orders.vortex').filter('gte:value:3').select('metric').limit(5).collect()"
        ),
        session_surface=(
            "session.read_vortex('orders.vortex').filter('gte:value:3').select('metric').limit(5).collect()"
        ),
        cli_command="vortex-filter-project",
        cli_args_template=(
            "vortex-filter-project <dataset.vortex> <tiny-predicate> <columns> --limit <n> "
            "--execute-local-primitive <memory_gb> <max_parallelism> --format json"
        ),
        supports_source_order_limit=True,
        required_evidence=(
            "vortex_filter_project_limit",
            "filter_project_local_execution",
            "source_order_limit",
            "execution_certificate",
            "native_io_certificate",
        ),
    ),
)


USER_SURFACE_GRADUATION_ROWS: tuple[UserSurfaceGraduationRow, ...] = (
    _graduation_row(
        "shared_native_workflow",
        "python_context",
        "SQL, Python and DataFrame declarations over the native engine",
        "high_level_context",
        "global_runtime_supported",
        cli_commands=("run", "vortex-prepare"),
        context_methods=("sql", "run", "read", "read_csv", "read_tsv", "read_json", "read_vortex",
                         "from_vortex_ipc",
                         "register", "table", "list_tables", "drop_view",
                         "from_rows", "from_result", "from_batches", "literal_table", "range", "sequence", "calendar",
                         "sql_values", "sql_literal_select", "dataframe_source_free_projection",
                         "dataframe_generated_with_column", "prepare_vortex", "session", "cancel", "close"),
        client_methods=("public_workflow_run", "public_workflow_batches", "vortex_prepare"),
        runtime_route="native_vortex_query",
        promotion_criteria="one native planner, source admission, resource policy and sink contract",
        evidence_refs=("native_vortex_plan_route_family", "result_schema_json",
                       "result_payload_complete", "native_vortex_result_export_all_targets_committed"),
        claim_boundary="Complete admitted local workflows; unsupported semantics fail explicitly with no external execution.",
    ),
    _graduation_row(
        "feature_gated_native_binary_objects",
        "python_context",
        "Managed binary ownership, external local ranges and explicit byte access",
        "feature_gated",
        "feature_gated",
        context_methods=("binary_object", "binary_object_store", "external_binary_object",
                         "import_binary_object", "binary_object_snapshot"),
        runtime_route="native_vortex_query",
        promotion_criteria=(
            "native Unix sessions admit object owners under explicit memory, storage and I/O policy; "
            "complete managed exports reopen independently of their source"
        ),
        evidence_refs=("python/tests/test_native_binary_object_binding.py",
                       "docs/architecture/native-managed-binary-objects-2026-11-06.md"),
        claim_boundary=(
            "Requires the native-binary-objects feature. Construction/import and byte reads are explicit "
            "operations; this matrix performs none of them. External references remain externally owned. "
            "Remote storage and compatibility-file descriptor exports are not admitted."
        ),
    ),
    _graduation_row(
        "context_construction",
        "python_context",
        "Context construction and environment/repo binding",
        "high_level_context",
        "side_effect_free_constructor",
        context_methods=("from_env", "from_repo", "resources", "resource_limits", "transport", "float_policy", "recursion_limit", "closed"),
        client_methods=("from_env", "from_repo", "resources", "resource_limits", "transport", "float_policy", "recursion_limit", "closed"),
        runtime_route="constructor_only_no_runtime_execution",
        promotion_criteria="constructs a high-level context without probing data, catalogs, or engines",
        evidence_refs=("context_constructor_no_side_effect_docstrings", "python_import_smoke"),
        claim_boundary="Construction is ergonomic API readiness only; it does not prove runtime support.",
    ),
    _graduation_row(
        "client_invocation_core",
        "python_client",
        "Low-level client invocation and binary resolution",
        "client_only",
        "explicit_cli_invocation",
        client_methods=("run", "binary_command", "cancel", "close", "release_prepared"),
        runtime_route="explicit_user_requested_cli_command",
        promotion_criteria=(
            "low-level escape hatch and explicit local worker lifecycle control stay available "
            "but are not promoted as context workflows"
        ),
        evidence_refs=("ShardLoomClient.run", "command_metadata", "no_fallback_policy"),
        claim_boundary=(
            "Client invocation is explicit CLI access and lifecycle control only; callers own "
            "command selection and no runtime support is implied by close()."
        ),
    ),
    _graduation_row(
        "metadata_capability_and_route_discovery",
        "python_context",
        "Status, capabilities, route reports, and release/claim diagnostics",
        "diagnostic_only",
        "side_effect_free_metadata_or_report",
        cli_commands=(
            "help",
            "command-metadata",
            "evidence-schema",
            "status",
            "runs-today",
            "capabilities",
            "doctor",
            "support-bundle",
            "compute-capability-matrix",
            "semantic-conformance-suite",
            "workload-certification-dossier",
            "claim-gate-closeout",
            "workflow-unsupported-plan",
        ),
        context_methods=(
            "smoke_check",
            "capabilities",
            "adapters",
            "adapter_registry",
            "functions",
            "operators",
            "sql_support",
            "dataframe_method_matrix",
            "front_door_parity_matrix",
            "front_door_semantic_surface_matrix",
            "user_surface_graduation_matrix",
            "user_route_capability_report",
            "local_vortex_primitive_route_report",
            "source_prepared_state_scope_report",
            "local_output_sink_scope_report",
            "dataframe_notebook_package_readiness",
            "etl_workflow_matrix",
            "compatibility_scoreboard",
            "wrapper_connector_registry",
            "deployment",
            "observability",
            "certification",
            "engines",
            "workflow_capabilities",
            "remote_api_capabilities",
            "cross_cg_capability_parity",
            "engine_selection",
            "engine_capability_matrix",
            "workload_certification_dossier",
            "claim_gate_closeout",
            "compute_capability_matrix",
            "semantic_conformance_suite",
            "sql_parse",
            "sql_bind",
            "sql_plan",
            "sql_execute",
        ),
        client_methods=(
            "status",
            "smoke_check",
            "runs_today",
            "command_metadata",
            "evidence_schema",
            "api_compat_plan",
            "python_wrapper_plan",
            "capabilities",
            "doctor",
            "support_bundle",
            "engine_selection_plan",
            "engine_capability_matrix",
            "workload_certification_dossier",
            "claim_gate_closeout",
            "compute_capability_matrix",
            "semantic_conformance_suite",
            "workflow_unsupported_plan",
            "workflow_readiness_smoke",
            "input_adapters",
            "input_plan",
            "vortex_input_plan",
            "vortex_read_plan",
            "execution_certificate_plan",
            "native_io_envelope_plan",
        ),
        runtime_route="side_effect_free_metadata_or_deterministic_diagnostic",
        promotion_criteria="safe discovery/report surfaces may be called from context but are not runtime support",
        evidence_refs=(
            "command_registry",
            "runs_today_support_matrix",
            "front_door_parity_matrix",
            "front_door_semantic_surface_matrix",
            "user_route_capability_report",
            "source_prepared_state_scope_report",
            "local_output_sink_scope_report",
        ),
        claim_boundary="Discovery and route reports classify support; they do not authorize execution or claims.",
    ),
    _graduation_row(
        "public_workflow_admission",
        "python_context",
        "Public workflow admission and preparation declarations",
        "high_level_context",
        "global_runtime_supported",
        cli_commands=("route", "prepare"),
        context_methods=("route", "prepare"),
        client_methods=(
            "public_workflow_route",
            "public_workflow_prepare",
        ),
        runtime_route="native_vortex_query",
        promotion_criteria=(
            "SQL, Python, DataFrame, and CLI requests use the same route envelope before "
            "execution; admitted run and prepare wrappers attach that metadata to runtime "
            "or preparation evidence"
        ),
        evidence_refs=(
            "public_workflow_route_schema_version",
            "public_workflow_execution_facade_schema_version",
            "command_registry",
            "python_route_parity_tests",
            "python_run_prepare_facade_tests",
            "shardloom_cli_public_workflow_route_run_prepare_tests",
        ),
        claim_boundary=(
            "The facade covers shared admission plus scoped admitted run/prepare wrappers only. "
            "It does not refresh benchmark timing, reroute every collect/write helper, or "
            "authorize broad SQL/DataFrame support."
        ),
    ),
    _graduation_row(
        "feature_gated_structured_local_inputs",
        "python_context",
        "Feature-gated Parquet, Arrow IPC, Avro, and ORC local input adapters",
        "feature_gated",
        "feature_gated",
        context_methods=("read_parquet", "read_arrow_ipc", "read_avro", "read_orc"),
        runtime_route="native_vortex_query",
        promotion_criteria=(
            "structured adapters are format-specific ingress only; admitted public workflows must "
            "bind direct source reads to the shared native runtime or return deterministic adapter blockers"
        ),
        evidence_refs=("feature_gated_structured_adapter_tests", "universal_input_contract"),
        claim_boundary=(
            "Feature-gated compatibility input adapters only; no separate structured-format execution "
            "engine, direct smoke product route, production adapter claim, or performance claim."
        ),
    ),
    _graduation_row(
        "native_diagnostics_and_primitive_wrappers",
        "python_client",
        "Explicit provider diagnostics and primitive convenience wrappers",
        "client_only",
        "report_only_or_explicit_low_level_cli",
        client_methods=("compatibility_source_smoke", "local_vortex_primitive_smoke",
                        "session_cache_smoke", "vortex_count", "vortex_count_where",
                        "vortex_filter", "vortex_filter_project", "vortex_project", "vortex_run"),
        runtime_route="native_vortex_query",
        promotion_criteria="Runtime requests use native provider admission; fixture diagnostics remain explicit.",
        evidence_refs=("command_registry", "native_vortex_plan_route_family", "no_fallback_policy"),
        claim_boundary="Low-level diagnostics and wrappers; no additional execution engine or benchmark route.",
    ),
    _graduation_row(
        "local_object_store_table_and_foundry_fixtures",
        "python_context",
        "Local-emulator object-store, local table, and Foundry-shaped fixture routes",
        "high_level_context",
        "fixture_smoke_supported",
        cli_commands=(
            "object-store-read-smoke",
            "object-store-write-smoke",
            "object-store-write-recovery-smoke",
            "object-store-partition-discovery-smoke",
            "local-table-metadata-read-smoke",
            "local-table-append-commit-rehearsal-smoke",
            "local-table-commit-recovery-smoke",
        ),
        context_methods=(
            "generated_output_to_object_store",
            "generated_output_to_partitioned_object_store",
            "foundry_generated_output",
            "object_store_read_smoke",
            "object_store_write_smoke",
            "object_store_write_recovery_smoke",
            "object_store_partition_discovery_smoke",
            "local_table_metadata_read_smoke",
            "local_table_append_commit_rehearsal_smoke",
            "local_table_commit_recovery_smoke",
        ),
        client_methods=(
            "local_table_metadata_read_smoke",
            "object_store_read_smoke",
            "object_store_write_smoke",
            "object_store_write_recovery_smoke",
            "object_store_partition_discovery_smoke",
            "local_table_append_commit_rehearsal_smoke",
            "local_table_commit_recovery_smoke",
        ),
        runtime_route="generated_source_output_to_local_emulator_or_local_manifest_fixture",
        promotion_criteria="only credential-safe local fixture routes are promoted",
        evidence_refs=("object_store_local_fixture_smokes", "local_table_commit_rehearsal", "foundry_local_proof"),
        claim_boundary="Local fixture/platform-shaped proof only; no live cloud, catalog, table commit, or Foundry runtime claim.",
    ),
    _graduation_row(
        "local_effect_sqlite_and_udf_fixtures",
        "python_context",
        "SQLite local fixture plus deterministic built-in UDF and embedding/vector fixtures",
        "high_level_context",
        "fixture_smoke_supported",
        cli_commands=(
            "sqlite-local-import-export-smoke",
            "udf-local-scalar-fixture-smoke",
            "embedding-vector-local-fixture-smoke",
        ),
        context_methods=(
            "sqlite_local_import_export_smoke",
            "udf_local_scalar_fixture_smoke",
            "embedding_vector_local_fixture_smoke",
        ),
        client_methods=(
            "sqlite_local_import_export_smoke",
            "udf_local_scalar_fixture_smoke",
            "embedding_vector_local_fixture_smoke",
        ),
        runtime_route="sqlite-local-import-export-smoke|udf-local-scalar-fixture-smoke|embedding-vector-local-fixture-smoke",
        promotion_criteria="only deterministic local fixture effects with explicit policy are promoted",
        evidence_refs=(
            "sqlite_fixture_smoke",
            "deterministic_udf_fixture",
            "deterministic_embedding_vector_fixture",
            "effect_budget_policy",
        ),
        claim_boundary="Scoped deterministic local fixtures only; arbitrary UDF, plugin, real LLM/API/model calls, vector services, and external effect execution remain gated.",
    ),
    _graduation_row(
        "extension_and_effect_diagnostics",
        "python_context",
        "Extension inspection and effect/UDF policy diagnostics",
        "diagnostic_only",
        "side_effect_free_metadata_or_report",
        cli_commands=(
            "extension-registry",
            "extension-inspect",
            "udf-registry",
            "udf-runtime-plan",
        ),
        context_methods=(
            "extension_registry",
            "extension_inspect",
            "udf_registry",
            "udf_runtime_plan",
        ),
        client_methods=(
            "extension_registry",
            "extension_inspect",
            "udf_registry",
            "udf_runtime_plan",
        ),
        runtime_route="side_effect_free_extension_or_effect_policy_report",
        promotion_criteria="inspection reports never load extension code or authorize arbitrary effects",
        evidence_refs=("extension_manifest_effect_capability_matrix", "effect_budget_plan"),
        claim_boundary="Diagnostic inspection only; no dynamic extension/plugin or arbitrary UDF runtime claim.",
    ),
    _graduation_row(
        "rest_remote_api_and_engine_diagnostics",
        "python_context",
        "REST, engine-mode, and remote API planning surfaces",
        "diagnostic_only",
        "side_effect_free_or_fixture_scoped",
        cli_commands=(
            "rest-api-contract-plan",
            "rest-api-plan-preview",
            "rest-api-local-lifecycle",
            "rest-api-event-stream",
            "rest-api-security-governance",
            "rest-api-data-plane",
        ),
        context_methods=(
            "rest_api_contract_plan",
            "serve_discovery_contract",
            "rest_api_plan_preview",
            "rest_api_local_lifecycle",
            "rest_api_event_stream",
            "rest_api_security_governance",
            "rest_api_data_plane",
            "live_change_contract_plan",
        ),
        client_methods=(
            "rest_api_contract_plan",
            "serve_discovery_contract",
            "rest_api_plan_preview",
            "rest_api_local_lifecycle",
            "rest_api_event_stream",
            "rest_api_security_governance",
            "rest_api_data_plane",
            "live_change_contract_plan",
        ),
        runtime_route="rest_contract_report_or_engine_mode_diagnostic",
        promotion_criteria="contract and engine-mode reports are exposed, while remote/live production execution remains gated",
        evidence_refs=("rest_event_remote_api_surface", "engine_selection_report"),
        claim_boundary="Contract/report scope only; no production REST, remote data-plane, streaming, or platform claim.",
    ),
    _graduation_row(
        "live_hybrid_fixture_runtime",
        "python_context",
        "Local live/hybrid fixture execution",
        "high_level_context",
        "fixture_smoke_supported",
        cli_commands=(
            "live-fixture-run",
            "hybrid-overlay-run",
            "live-hybrid-state-transition-smoke",
            "live-hybrid-durable-checkpoint-smoke",
        ),
        context_methods=(
            "live_fixture_run",
            "hybrid_overlay_run",
            "live_hybrid_state_transition_smoke",
            "live_hybrid_durable_checkpoint_smoke",
        ),
        client_methods=(
            "live_fixture_run",
            "hybrid_overlay_run",
            "live_hybrid_state_transition_smoke",
            "live_hybrid_durable_checkpoint_smoke",
        ),
        runtime_route="live-fixture-run|hybrid-overlay-run|live-hybrid-state-transition-smoke|live-hybrid-durable-checkpoint-smoke",
        promotion_criteria="only in-memory local fixture live/hybrid operators and explicit local checkpoint/changelog fixture writes are promoted",
        evidence_refs=(
            "live_hybrid_fixture_evidence",
            "live_hybrid_state_transition_fixture",
            "live_hybrid_local_checkpoint_fixture",
            "engine_selection_report",
            "no_fallback_evidence",
        ),
        claim_boundary="Local fixture scope only; local checkpoint/changelog smoke is explicit caller-provided filesystem output; no production streaming, remote state, exactly-once, broker, object-store, Vortex micro-segment, cold promotion, or platform live/hybrid claim.",
    ),
    _graduation_row(
        "distributed_local_fixture_runtime",
        "python_context",
        "Local distributed fixture execution",
        "high_level_context",
        "fixture_smoke_supported",
        cli_commands=("distributed-local-fixture-run",),
        context_methods=("distributed_local_fixture_run",),
        client_methods=("distributed_local_fixture_run",),
        runtime_route="distributed-local-fixture-run",
        promotion_criteria="only the in-process local coordinator/worker fixture is promoted",
        evidence_refs=(
            "local_distributed_fixture_runtime",
            "distributed_execution_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary="Local in-process distributed fixture scope only; no remote workers, object-store split distribution, remote shuffle, spill IO, production distributed, or performance claim.",
    ),
    _graduation_row(
        "materialized_python_interop_boundaries",
        "python_context",
        "Pandas, Arrow, IPC, and decoded materialized input boundaries",
        "high_level_context",
        "global_runtime_supported",
        context_methods=("from_pandas", "from_arrow_table", "from_arrow_ipc"),
        runtime_route="bounded_materialization_container_boundary|native_columnar_input|generated_rows_reentry_boundary",
        promotion_criteria=(
            "Bounded exports decode explicitly. Arrow tables and IPC streams enter the native "
            "columnar owner. Process declarations and pandas inputs use typed rows."
        ),
        evidence_refs=(
            "decoded_materialization_interop",
            "bounded_materialization_contract",
            "optional_dependency_policy",
            "generated_source_user_rows",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Scoped materialization and re-entry boundaries only; pandas, Arrow, and NumPy are "
            "optional containers, not execution engines. No hidden external-engine fallback, "
            "unbounded materialization, object-store/table materialization, or performance claim."
        ),
    ),
    _graduation_row(
        "benchmark_release_and_claim_planning",
        "python_client",
        "Benchmark, release, claim, optimizer, table, object-store, and commit planning commands",
        "client_only",
        "report_only_or_explicit_low_level_cli",
        client_methods=(
            "dynamic_work_shaping_plan",
            "sizing_feedback_plan",
            "benchmark_plan",
            "benchmark_constitution",
            "benchmark_claim_evidence_plan",
            "world_class_sufficiency_plan",
            "translation_plan",
            "plan_import",
            "plan_export",
            "vortex_output_plan",
            "vortex_write_intent_plan",
            "vortex_output_payload_plan",
            "vortex_staged_manifest_file_plan",
            "vortex_commit_marker_plan",
            "vortex_commit_intent_plan",
            "vortex_commit_protocol_plan",
            "vortex_local_commit_recovery_plan",
            "table_compat_plan",
            "table_intelligence_plan",
            "layout_health_plan",
            "compaction_plan",
            "catalog_metadata_gate",
            "object_store_runtime_gate",
            "object_store_request_plan",
            "object_store_range_plan",
            "object_store_coalesce_plan",
            "object_store_schedule_plan",
            "object_store_checkpoint_retry_plan",
            "object_store_commit_plan",
            "correctness_plan",
            "explain",
            "optimizer_plan",
            "estimate",
        ),
        runtime_route="explicit_low_level_cli_report_or_benchmark_command",
        promotion_criteria="available through ShardLoomClient but not promoted as default context workflows",
        evidence_refs=("release_readiness_gate", "benchmark_publication_claim_gate", "no_fallback_policy"),
        claim_boundary="Planning/benchmark/report access only; no public release, production, superiority, or Spark-replacement claim.",
    ),
)


FRONT_DOOR_SEMANTIC_SURFACE_ROWS: tuple[FrontDoorSemanticSurfaceRow, ...] = (
    _semantic_surface_row(
        "dataframe_construction_read_apis",
        "dataframe",
        "construction/read APIs",
        "ctx.read/read_csv/read_parquet/read_json/read_vortex/from_rows/range declare ShardLoom sources; adapters normalize to the admitted source state before runtime.",
        "No hidden pandas/Polars construction backend; feature-gated readers and remote/table sources return deterministic adapter or platform diagnostics.",
        required_evidence=(
            "dataframe_method_matrix",
            "user_route_capability_report",
            "v1_front_door_runtime_scope",
        ),
        claim_boundary="Scoped source declaration and adapter normalization, not broad DataFrame-library compatibility.",
    ),
    _semantic_surface_row(
        "dataframe_selection_projection",
        "dataframe",
        "selection/projection",
        "select/project/aliases/drop/rename and column expressions lower into ShardLoom plan nodes for admitted sources and sinks.",
        "Unsupported nested selectors, ambiguous aliases, or unadmitted expression forms block before execution.",
        required_evidence=("dataframe_method_matrix", "front_door_parity_matrix"),
        claim_boundary="Equivalent semantics only for admitted projection and alias families.",
    ),
    _semantic_surface_row(
        "dataframe_filtering",
        "dataframe",
        "filtering",
        "Boolean masks, comparisons, SQL-null-aware predicate forms, and admitted expression filters lower into native routes.",
        "Alignment-dependent masks, callable masks, and unsupported null behavior return stable diagnostics.",
        required_evidence=("dataframe_method_matrix", "admitted_semantics_matrix"),
        claim_boundary="Scoped predicate equivalence; no pandas/Polars mask alignment claim.",
    ),
    _semantic_surface_row(
        "dataframe_type_system",
        "dataframe",
        "type system",
        "Declared int, float, decimal, string, bool, date, timestamp, nullability, binary, and scoped nested dtypes are tracked in ShardLoom schemas.",
        "Pandas extension dtype parity, locale/timezone policy gaps, variants, and broad nested dtype behavior are deterministic blockers.",
        required_evidence=("dataframe_method_matrix", "admitted_semantics_matrix"),
        claim_boundary="ShardLoom dtype semantics, not pandas extension dtype compatibility.",
    ),
    _semantic_surface_row(
        "dataframe_casts_coercion",
        "dataframe",
        "casts/coercion",
        "astype/cast/try-cast shapes lower to typed ShardLoom casts with invalid-cast, overflow, and nullable conversion evidence where admitted.",
        "errors='ignore', non-exact decimal policy, and unadmitted coercions block with typed diagnostics.",
        required_evidence=("dataframe_method_matrix", "admitted_semantics_matrix"),
        claim_boundary="Scoped typed cast semantics only.",
    ),
    _semantic_surface_row(
        "dataframe_missing_data",
        "dataframe",
        "missing data",
        "isna/notna/dropna/fillna/fill_null use declared ShardLoom null semantics for admitted scalar and projection shapes.",
        "Pandas-NA/index alignment differences, column-axis result-shape cleanup, inplace mutation, method/limit fill, and broad mixed-dtype null fill semantics remain outside the claim.",
        required_evidence=("dataframe_method_matrix", "admitted_semantics_matrix"),
        claim_boundary="SQL-null-aware ShardLoom semantics, not broad pandas missing-data parity.",
    ),
    _semantic_surface_row(
        "dataframe_aggregation",
        "dataframe",
        "aggregation",
        "Shared native scalar/grouped measures cover count/sum/mean/min/max, exact distinct "
        "sum/avg, population/sample variance and standard deviation, covariance/correlation, "
        "exact median/quantiles, ordered first/last/arg_min/arg_max, and list/array_agg/string_agg. "
        "Aggregate FILTER and GROUPING SETS/ROLLUP/CUBE/GROUPING_ID compose through declared "
        "DataFrame, SQL, and typed relation surfaces where input types and resource admission permit.",
        "Unlisted reducers, arbitrary custom reductions, unsupported type/resource combinations, "
        "and shape-dependent pandas outputs block; this does not claim general pandas aggregate "
        "parity or arbitrary decimal statistics.",
        required_evidence=("dataframe_method_matrix", "front_door_parity_matrix"),
        claim_boundary="Scoped aggregate equivalence for admitted operators.",
    ),
    _semantic_surface_row(
        "dataframe_joins",
        "dataframe",
        "joins",
        "Explicit-key and admitted predicate joins lower to ShardLoom join routes with declared null and duplicate-key boundaries.",
        "Implicit key inference, suffix reconciliation, complex keys, and unadmitted join types block deterministically.",
        required_evidence=("dataframe_method_matrix", "front_door_parity_matrix"),
        claim_boundary="Scoped join semantics only.",
    ),
    _semantic_surface_row(
        "dataframe_ordering_window",
        "dataframe",
        "ordering/window-ish behavior",
        "Ordering, rolling, ranking/navigation and aggregate/value ROWS/GROUPS/RANGE frames lower to the shared native window family; literal numeric/fixed-duration bounds, peers and exclusions use explicit order/null policy. One finite batch source may be consumed once, and an explicit local spill policy selects bounded native window state.",
        "Named windows, variable frame offsets, calendar-month intervals, IGNORE NULLS, repeated batch sources and implicit null-order assumptions remain outside the claim.",
        required_evidence=("dataframe_method_matrix", "clickbench_olap_runtime_coverage"),
        claim_boundary="Scoped ordering/window semantics with explicit boundedness.",
    ),
    _semantic_surface_row(
        "dataframe_reshaping",
        "dataframe",
        "reshaping",
        "Scoped melt/pivot/pivot_table/explode shapes are admitted only where cardinality expansion and output columns are explicit.",
        "Broad reshape parity, multi-level nested-field accessor explode variants, index-preserving reshapes, and ambiguous cardinality expansion block.",
        required_evidence=("dataframe_method_matrix", "workflow_planning_diagnostics"),
        claim_boundary="Scoped explicit-cardinality reshape semantics.",
    ),
    _semantic_surface_row(
        "dataframe_materialization",
        "dataframe",
        "materialization",
        "bounded collect/to_python_objects/to_pandas/to_arrow/to_numpy/write_* expose explicit decode/materialization or sink evidence.",
        "Unbounded materialization, hidden decoded runtime, or sinks without native/export contracts fail closed.",
        required_evidence=("dataframe_method_matrix", "local_output_sink_scope_report"),
        claim_boundary="Decoded containers are output boundaries, not execution engines.",
    ),
    _semantic_surface_row(
        "dataframe_index_semantics",
        "dataframe",
        "index semantics",
        "Scoped set_index/reset_index/sort_index behavior is represented explicitly in the ShardLoom plan where admitted.",
        "Hidden pandas-style index state, multi-index behavior, and implicit row identity are deterministic blockers.",
        required_evidence=("dataframe_method_matrix", "workflow_planning_diagnostics"),
        claim_boundary="Explicit ShardLoom row/order state only; no broad pandas index compatibility.",
    ),
    _semantic_surface_row(
        "dataframe_expression_callable_apis",
        "dataframe",
        "expression/callable APIs",
        "Declarative ShardLoom expressions, numeric eval/transform, and plan-only apply/pipe are admitted where typed and side-effect-free.",
        "Python callable apply/map/pipe/eval and effectful UDFs require typed/sandboxed contracts and otherwise block before execution.",
        required_evidence=("dataframe_method_matrix", "modular_extensibility_policy"),
        claim_boundary="Typed declarative expressions only; no hidden Python callable execution.",
    ),
    _semantic_surface_row(
        "dataframe_determinism",
        "dataframe",
        "determinism",
        "sample/random_state/order-sensitive helpers require explicit boundedness and stable seeds or source-order evidence.",
        "Unseeded, weighted, backend-dependent, or non-deterministic semantics block.",
        required_evidence=("dataframe_method_matrix", "workflow_planning_diagnostics"),
        claim_boundary="Deterministic ShardLoom semantics only.",
    ),
    _semantic_surface_row(
        "dataframe_errors_blockers",
        "dataframe",
        "errors/blockers",
        "Unsupported APIs fail before execution with stable blocker IDs, next_action text, and no-fallback evidence.",
        "Generic unsupported prose, silent materialization, and post-read failures are validator gaps.",
        required_evidence=("dataframe_method_matrix", "diagnostics_capabilities_policy"),
        claim_boundary="Deterministic diagnostics are part of the public surface.",
    ),
    _semantic_surface_row(
        "dataframe_fallback_boundary",
        "dataframe",
        "fallback boundary",
        "pandas, Polars, DuckDB, Spark, DataFusion, and other engines may be optional containers, tests, or baselines only.",
        "They must never execute unsupported ShardLoom runtime work as hidden fallback.",
        required_evidence=("no_fallback_policy", "front_door_parity_matrix"),
        claim_boundary="No external-engine fallback execution.",
    ),
    _semantic_surface_row(
        "sql_parser_grammar_scope",
        "sql",
        "parser grammar",
        "Admitted SELECT/local-source syntax, VALUES/literal output, joins, grouping, ordering, scoped subqueries, set ops, ordinary/materialized CTEs, and single-frontier recursive UNION [ALL] use shared native routes.",
        "Broad dialect grammar, DDL/DML, nonlinear or mutually recursive CTEs, correlated retained definitions, arbitrary functions, and unadmitted syntax return deterministic parser or route diagnostics.",
        required_evidence=("admitted_semantics_matrix", "sql_python_dataframe_parity_gate"),
        claim_boundary="Scoped SQL-standard-inspired query grammar; not broad SQL-standard/ANSI-style compliance.",
    ),
    _semantic_surface_row(
        "sql_binder_name_resolution",
        "sql",
        "binder/name resolution",
        "Aliases, source-qualified subqueries, quoted local source refs, and ambiguity checks are admitted for documented routes.",
        "Correlated or ambiguous references outside the admitted binder contract block with stable diagnostics.",
        required_evidence=("admitted_semantics_matrix", "sql_local_source_runtime_tests"),
        claim_boundary="Scoped binder semantics only.",
    ),
    _semantic_surface_row(
        "sql_type_system",
        "sql",
        "type system",
        "Integers, decimals, floats, strings, dates, timestamps, booleans, binary, nullability, and scoped nested dtypes are tracked where admitted.",
        "Intervals, locale/timezone policy, variants, union dtypes, and broad nested accessors remain outside the claim unless explicitly admitted.",
        required_evidence=("admitted_semantics_matrix", "semantic_conformance_suite"),
        claim_boundary="Documented ShardLoom SQL dtype subset.",
    ),
    _semantic_surface_row(
        "sql_casts_coercion",
        "sql",
        "type coercion/casts",
        "Explicit casts and exact admitted decimal coercions preserve precision/scale evidence where supported.",
        "Implicit cast breadth, overflow ambiguity, and non-exact decimal policy gaps block.",
        required_evidence=("admitted_semantics_matrix", "semantic_conformance_suite"),
        claim_boundary="Scoped explicit cast/coercion semantics.",
    ),
    _semantic_surface_row(
        "sql_null_semantics",
        "sql",
        "NULL semantics",
        "Three-valued predicate logic, IS NULL, null-safe comparisons, IN/NOT IN, EXISTS, and aggregate null handling are covered for admitted rows.",
        "Unadmitted null ordering, nested null membership, or pandas-NA-style behavior block.",
        required_evidence=("admitted_semantics_matrix", "semantic_conformance_suite"),
        claim_boundary="Scoped SQL NULL semantics.",
    ),
    _semantic_surface_row(
        "sql_relational_semantics",
        "sql",
        "relational semantics",
        "Bag semantics, DISTINCT, grouping, HAVING, set operations, and duplicate handling are admitted for documented local-source and Vortex routes.",
        "Broad relational algebra coverage or unsupported grouping/duplicate shapes block.",
        required_evidence=("admitted_semantics_matrix", "front_door_parity_matrix"),
        claim_boundary="Scoped relational semantics, not full database behavior.",
    ),
    _semantic_surface_row(
        "sql_operator_semantics",
        "sql",
        "operator semantics",
        "Comparison, arithmetic, LIKE, RLIKE/REGEXP, BETWEEN-style predicates, CASE, boolean precedence, binary helpers, and temporal helpers are admitted where covered by evidence rows.",
        "Unsupported functions, locale/collation behavior, arbitrary interval arithmetic, and unadmitted operators block.",
        required_evidence=("admitted_semantics_matrix", "semantic_conformance_suite"),
        claim_boundary="Scoped operator semantics only.",
    ),
    _semantic_surface_row(
        "sql_aggregates",
        "sql",
        "aggregates",
        "Shared native SQL/typed measures cover COUNT(*), COUNT(col), SUM/AVG/mean, MIN/MAX, "
        "exact SUM/AVG DISTINCT, population/sample variance and standard deviation, "
        "covariance/correlation, exact median/quantiles, ordered first/last/arg_min/arg_max, "
        "and list/array_agg/string_agg. Aggregate FILTER and GROUPING SETS/ROLLUP/CUBE/GROUPING_ID "
        "compose where declared and admitted input types/resources permit.",
        "Unlisted reducers, hidden unsupported aggregate expressions, unsupported type/resource "
        "combinations, and unsupported result shapes block; arbitrary decimal statistical support "
        "is not implied.",
        required_evidence=("admitted_semantics_matrix", "clickbench_olap_runtime_coverage"),
        claim_boundary="Scoped aggregate semantics.",
    ),
    _semantic_surface_row(
        "sql_joins",
        "sql",
        "joins",
        "Inner/left/right/full/cross or predicate joins are admitted only where the route evidence says the join type, null behavior, and duplicate-key behavior are implemented.",
        "Natural/using joins, complex keys, implicit key inference, and unsupported outer semantics block.",
        required_evidence=("admitted_semantics_matrix", "front_door_parity_matrix"),
        claim_boundary="Documented join subset only.",
    ),
    _semantic_surface_row(
        "sql_subqueries",
        "sql",
        "subqueries",
        "Scalar, row-value, source-qualified, correlated, EXISTS/NOT EXISTS, IN/NOT IN, and quantified ANY/ALL variants are admitted only for the covered local-source families.",
        "Arbitrary correlated plans, unbound source qualifiers, unsupported outer references, and complex subquery membership block.",
        required_evidence=("admitted_semantics_matrix", "sql_local_source_runtime_tests"),
        claim_boundary="Scoped subquery semantics.",
    ),
    _semantic_surface_row(
        "sql_windows",
        "sql",
        "window functions",
        "Rank/offset/distribution plus framed COUNT/COUNT DISTINCT/SUM/AVG/MIN/MAX/FIRST_VALUE/LAST_VALUE/NTH_VALUE share native ROWS/GROUPS/RANGE, peer, exclusion and default-frame semantics. One finite batch source may be consumed once, and an explicit local spill policy selects bounded native window state.",
        "Named windows, variable offsets, calendar-month intervals, IGNORE NULLS, repeated batch sources and unspecified nullable ordering block.",
        required_evidence=("admitted_semantics_matrix", "clickbench_olap_runtime_coverage"),
        claim_boundary="Scoped window semantics only.",
    ),
    _semantic_surface_row(
        "sql_ordering_collation",
        "sql",
        "ordering/collation",
        "ORDER BY, explicit NULLS FIRST/LAST, binary/string comparisons, and stable top-N routes are admitted where evidence exists.",
        "Locale collation, case-insensitive locale policy, and implicit null/collation assumptions block.",
        required_evidence=("admitted_semantics_matrix", "semantic_conformance_suite"),
        claim_boundary="Scoped ordering semantics with documented deviations.",
    ),
    _semantic_surface_row(
        "sql_errors_edge_cases",
        "sql",
        "errors and edge cases",
        "Division by zero, invalid casts, ambiguous references, non-admitted syntax, non-admitted output policy, and overwrite policy emit deterministic diagnostics.",
        "Errors must not be hidden by fallback execution or decoded compatibility paths.",
        required_evidence=("admitted_semantics_matrix", "diagnostics_capabilities_policy"),
        claim_boundary="Stable SQL diagnostics are part of the public surface.",
    ),
    _semantic_surface_row(
        "sql_fallback_boundary",
        "sql",
        "fallback boundary",
        "SQL is a frontend into ShardLoom planning and Vortex-native execution/provider routes.",
        "DataFusion, DuckDB, Spark, Polars, pandas, and Vortex query-engine integrations must not execute unsupported SQL as fallback.",
        required_evidence=("no_fallback_policy", "front_door_parity_matrix"),
        claim_boundary="No external query-engine fallback execution.",
    ),
    _semantic_surface_row(
        "shared_claim_vocabulary",
        "shared",
        "public claim vocabulary",
        "Public copy may claim documented scoped semantic subsets, deterministic blockers, and no-fallback evidence for admitted routes.",
        "Do not claim broad pandas compatibility, Polars compatibility, DataFrame compatibility, or SQL-standard/ANSI-style compliance.",
        required_evidence=("front_door_semantic_surface_matrix", "release_docs_review"),
        claim_boundary="Claim the selected surface and evidence tier, not broad ecosystem compatibility.",
    ),
)


FRONT_DOOR_PARITY_ROWS: tuple[FrontDoorParityRow, ...] = (
    _front_door_row(
        "local_file_filter_project_limit",
        "local file read, filter, project, limit, collect, metadata profile, and native Vortex write",
        "global_runtime_supported",
        sql_surface="ctx.sql(\"SELECT ... FROM 'local.csv' WHERE ... LIMIT ...\").collect()",
        python_surface="ctx.sql(...), ctx.read(...), LazyFrame.collect(), LazyFrame.write_vortex() where provider-admitted",
        dataframe_surface="ctx.read_csv(...).filter(...).select(...).limit(...).collect(); compatibility write_* blockers unless native export exists",
        shared_runtime_path="vortex-prepare->native_vortex_primitive_or_provider",
        parity_status="equivalent_admitted_scope",
        performance_equivalence_status="same_vortex_middle_no_benchmark_claim",
        runtime_execution=True,
        data_read=True,
        materialization_required=False,
        required_evidence=(
            "vortex_prepare",
            "native_vortex_primitive_or_provider_route",
            "python_runtime_surface_promotion_tests",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "SQL, Python, and DataFrame-style local file filter/project/limit workflows normalize "
            "into Vortex before admitted native primitive/provider execution, and base-source "
            "profile uses the metadata-first Vortex profile route. Row-level distinct, "
            "compatibility exports, and unsupported operator shapes block deterministically. This "
            "does not claim arbitrary SQL, remote/table sources, or benchmarked performance "
            "equivalence."
        ),
    ),
    _front_door_row(
        "local_file_join_aggregate_sort_window",
        "local file joins, grouped/scalar aggregates, top-N, computed columns, and windows",
        "global_runtime_supported",
        sql_surface="ctx.sql(\"SELECT ... JOIN/GROUP BY/ORDER BY/window ... FROM 'local.csv'\")",
        python_surface="ctx.sql(...), LazyFrame.join(condition=predicate)/group_by/agg/sort/window",
        dataframe_surface="ctx.read(...).join(condition=predicate).group_by(...).agg(...).sort(...).window(...)",
        shared_runtime_path="vortex-prepare->shared ShardLoom-native runtime",
        parity_status="equivalent_admitted_scope",
        performance_equivalence_status="same_vortex_middle_no_benchmark_claim",
        runtime_execution=True,
        data_read=True,
        materialization_required=False,
        required_evidence=(
            "vortex_prepare",
            "python_query_builder_tests",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Local SQL and DataFrame operations normalize into Vortex and use shared "
            "ShardLoom-native planning and execution. Windows, arbitrary SQL grammar, arbitrary "
            "expressions, remote sources, and production semantic completeness remain outside this "
            "row."
        ),
    ),
    _front_door_row(
        "generated_source_output",
        "source-free generated rows, ranges, sequences, SQL VALUES, and literal projections",
        "global_runtime_supported",
        sql_surface="ctx.sql_values(...), ctx.sql_literal_select(...), ctx.sql(...).write_*",
        python_surface="ctx.from_rows(...), ctx.range(...), ctx.sequence(...), ctx.calendar(...)",
        dataframe_surface="ctx.dataframe_source_free_projection(...), ctx.dataframe_generated_with_column(...)",
        shared_runtime_path="generated-source runtime family",
        parity_status="equivalent_admitted_scope",
        performance_equivalence_status="same_runtime_family_no_benchmark_claim",
        runtime_execution=True,
        write_io=True,
        materialization_required=True,
        required_evidence=(
            "generated_source_user_rows_runtime",
            "generated_source_range_runtime",
            "generated_source_sequence_runtime",
            "generated_source_sql_runtime",
            "output_native_io_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Generated SQL, Python, and DataFrame-style source-free workflows are admitted for "
            "local output runtime. Generated rows are an input adapter and must re-enter through a "
            "Vortex-preparable route for runtime-ready claims. This is generated-output parity, "
            "not broad SQL/DataFrame runtime or remote sink support."
        ),
    ),
    _front_door_row(
        "schema_quality_preview",
        "schema inspection, validation, data-quality summaries, preview/head/take",
        "production_admitted_local_workflow",
        runtime_gap_status="admitted_scope",
        sql_surface="ctx.sql(...).schema/validate_schema/data_quality/preview/head/take",
        python_surface="LazyFrame.schema/validate_schema/data_quality/preview/head/take",
        dataframe_surface="DataFrame-style schema/data-quality/preview helpers",
        shared_runtime_path="local source -> direct native source binding -> bounded collect/schema/materialization evidence",
        parity_status="equivalent_admitted_scope",
        performance_equivalence_status="same_vortex_middle_no_benchmark_claim",
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "bounded_schema_report_contract",
            "bounded_materialization_contract",
            "front_door_equivalence_tests",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Scoped local schema, validation, data-quality, preview/head/take, and bounded display "
            "helpers are admitted after native source admission through the shared local workflow "
            "evidence path. Object-store/table schema discovery, arbitrary SQL/DataFrame breadth, "
            "and benchmark-backed performance equivalence remain blocked."
        ),
    ),
    _front_door_row(
        "local_vortex_primitive_runtime",
        "local Vortex count, count-where, filter, project, filter-project, scalar aggregate, and primitive row-export sinks",
        "global_runtime_supported",
        sql_surface=(
            "ctx.sql(\"SELECT COUNT(*)/SUM(...)/columns FROM 'local.vortex' WHERE ... LIMIT ...\")"
            ".collect/write_json/write_jsonl/write_csv/fanout"
        ),
        python_surface=(
            "ctx.read_vortex(...).count/filter/select/agg/collect/write_json/write_jsonl/write_csv/fanout "
            "scoped primitive reports"
        ),
        dataframe_surface=(
            "read_vortex(...).filter/select/count/agg/collect/write_json/write_jsonl/write_csv/fanout "
            "scoped primitive reports"
        ),
        shared_runtime_path=(
            "vortex-run/vortex-count-where/vortex-filter/vortex-project/"
            "vortex-filter-project/vortex-local-primitive-row-export"
        ),
        parity_status="equivalent_admitted_scope",
        performance_equivalence_status="same_runtime_family_no_benchmark_claim",
        runtime_execution=True,
        data_read=True,
        required_evidence=(
            "vortex_local_primitive_runtime",
            "native_vortex_primitive_row_export_contract",
            "sql_vortex_primitive_tests",
            "python_query_builder_tests",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Scoped SQL, Python, and DataFrame-style local Vortex primitive report workflows "
            "share ShardLoom's explicit Vortex primitive command family for count, count-where, "
            "filter, project, filter-project, scalar aggregate, optional source-order limit, and "
            "scoped JSON-array/JSONL/CSV row export plus JSONL/CSV fanout with an explicit "
            "decode/materialization boundary. Native `.vortex` "
            "input is already at the Vortex boundary, so this row is the direct Vortex-normalized "
            "case. Structured Parquet/Arrow IPC/Avro/ORC compatibility exports for scoped ARRAY/STRUCT "
            "projections are tracked in the typed nested compatibility sink row. This is not broad "
            "Vortex SQL/DataFrame parity, object-store runtime, or "
            "benchmark-backed performance equivalence."
        ),
    ),
    _front_door_row(
        "typed_nested_compatibility_sink",
        "computed typed nested compatibility sink output for scoped ARRAY/STRUCT projections",
        "global_runtime_supported",
        sql_surface=(
            "ctx.sql(\"SELECT ARRAY[...] AS values, STRUCT(...) AS payload FROM 'local.csv'\")"
            ".write_parquet/write_arrow_ipc/write_avro/write_orc"
        ),
        python_surface=(
            "ctx.sql(...).write_parquet/write_arrow_ipc/write_avro/write_orc and "
            "ctx.read(...).with_columns({'values': sl.array(...), 'payload': sl.struct(...)})"
        ),
        dataframe_surface=(
            "DataFrame-style with_columns(array/struct).write_parquet/write_arrow_ipc/write_avro/write_orc"
        ),
        shared_runtime_path=(
            "compatibility input -> direct native source binding -> native_vortex expression_project "
            "structured row export -> Parquet/Arrow IPC/Avro/ORC compatibility sink"
        ),
        parity_status="equivalent_admitted_scope",
        performance_equivalence_status="same_vortex_middle_no_benchmark_claim",
        runtime_execution=True,
        data_read=True,
        write_io=True,
        materialization_required=True,
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "typed_nested_expression_lowering",
            "native_vortex_derived_compatibility_export_contract",
            "python_query_builder_tests",
            "output_replay_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Scoped ARRAY literal and STRUCT-from-source-column projections over local CSV/JSONL "
            "after native source admission, or native `.vortex` input, can export through ShardLoom's "
            "native Vortex structured row stream into Parquet, Arrow IPC, Avro, and ORC compatibility "
            "sinks with explicit decode/materialization evidence. Native Vortex output retains its "
            "separate fidelity contract. This does not claim all-null computed nested columns without child-schema "
            "evidence, broad nested ordering, complex-key joins, production SQL nested parity, or "
            "benchmarked performance equivalence."
        ),
    ),
    _front_door_row(
        "native_vortex_general_runtime",
        "general admitted native Vortex and direct local read, transform, and write workflows",
        "global_runtime_supported",
        runtime_gap_status="admitted_scope",
        sql_surface="admitted SQL `.vortex` and direct local workflows using the shared native Vortex plan contract",
        python_surface="ctx.read_vortex(...), local LazyFrame.collect(), profile, and write_* for admitted operator/sink families",
        dataframe_surface="read_vortex(...).filter/select/group_by/join/nlargest/cast/contains/profile/write_* for admitted operator families",
        shared_runtime_path="native_vortex_unified_plan over primitive/provider/profile/sink capillaries",
        parity_status="equivalent_admitted_scope",
        performance_equivalence_status="same_vortex_middle_no_benchmark_claim",
        runtime_execution=True,
        data_read=True,
        write_io=True,
        materialization_required=True,
        required_evidence=(
            "vortex_input_normalization_boundary",
            "native_vortex_unified_plan_contract",
            "primitive_provider_profile_sink_capillary_coverage",
            "typed_result_sink_contract",
            "execution_certificate",
            "native_io_certificate",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Admitted SQL, Python, and DataFrame-style native `.vortex` inputs, plus local "
            "compatibility sources after native source admission, share the `native_vortex_unified_plan` "
            "contract for primitive, provider, profile, and declared sink capillaries. This covers "
            "only the documented operator families and explicit typed result/sink boundaries; it "
            "does not claim arbitrary SQL/DataFrame breadth, object-store/table runtime, UDF/effect "
            "execution, or benchmarked performance equivalence."
        ),
    ),
    _front_door_row(
        "decoded_materialization_interop",
        "pandas, Arrow table, Arrow IPC, NumPy, and notebook display materialization",
        "production_admitted_local_workflow",
        runtime_gap_status="admitted_scope",
        sql_surface="ctx.sql(...).to_python_objects/to_pandas/to_arrow/to_numpy/display",
        python_surface="from_pandas/from_arrow_table/from_arrow_ipc and LazyFrame to_* helpers",
        dataframe_surface="DataFrame-style bounded materialization and notebook preview helpers",
        shared_runtime_path=(
            "local source -> direct native source binding -> bounded local collect -> optional "
            "container conversion boundary"
        ),
        parity_status="equivalent_admitted_scope",
        performance_equivalence_status="same_vortex_middle_no_benchmark_claim",
        runtime_execution=True,
        data_read=True,
        materialization_required=True,
        required_evidence=(
            "vortex_prepared_state_or_native_vortex_input",
            "bounded_materialization_contract",
            "decoded_materialization_policy",
            "arrow_interop_boundary",
            "notebook_display_contract",
            "no_fallback_evidence",
            "optional_dependency_policy",
        ),
        claim_boundary=(
            "Bounded decoded Python/Arrow/NumPy/display interop is admitted only after local "
            "compatibility inputs are bound and collected through the shared native local "
            "workflow. Optional packages are containers or compatibility encoders, not execution "
            "engines. This row does not claim object-store/table materialization, arbitrary "
            "SQL/DataFrame breadth, or benchmark-backed performance equivalence."
        ),
    ),
    _front_door_row(
        "object_store_lakehouse_catalog",
        "object-store, lakehouse/table, catalog, commit, and remote sink workflows",
        "external_production_io_gate_pending",
        runtime_gap_status="external_environment_gate_pending",
        sql_surface="local table/object-store fixture reports only; remote/table SQL production proof requires external environments",
        python_surface="local-emulator object-store, local table-manifest, and Foundry-shaped fixture helpers",
        dataframe_surface="DataFrame remote/table production read/write proof requires external environments",
        shared_runtime_path=(
            "local fixture generated-source/object-store/table manifest routes; real "
            "S3/GCS/ADLS/catalog/Foundry runtime gated on maintainer-provided environments"
        ),
        parity_status="front_door_gap",
        performance_equivalence_status="not_claim_grade",
        blocker_id="cg9.cg10.cg21.production_io_front_door_missing",
        required_evidence=(
            "local_object_store_fixture_evidence",
            "local_table_manifest_fixture_evidence",
            "local_foundry_shaped_fixture_evidence",
            "vortex_input_normalization_boundary",
            "credentialed_object_store_runtime",
            "credential_policy",
            "external_catalog_table_runtime",
            "production_commit_protocol",
            "external_retry_recovery_evidence",
            "front_door_equivalence_tests",
        ),
        claim_boundary=(
            "Local object-store/table/Foundry-shaped fixture routes are available through scoped "
            "context helpers and reports. Real S3/GCS/ADLS, managed catalog, production table "
            "commit, and Foundry production workflows remain external-environment gates with "
            "deterministic no-fallback diagnostics."
        ),
    ),
    _front_door_row(
        "arbitrary_sql_python_dataframe_breadth",
        "scoped SQL, Python expression, DataFrame API, UDF/effect-boundary language surface",
        "global_runtime_supported",
        runtime_gap_status="admitted_scope",
        sql_surface=(
            "documented SQL-standard-inspired SELECT subset with parser, binder, operator, "
            "null, join, subquery, window, set-operation, and deterministic diagnostic coverage"
        ),
        python_surface=(
            "ctx.read/read_csv/read_json/read_vortex/sql plus LazyFrame declarative expressions, "
            "plan transforms, materialization, and write helpers for admitted Vortex-normalized routes"
        ),
        dataframe_surface=(
            "documented pandas/Polars-style subset: construction/read, projection/filter, casts, "
            "null helpers, aggregates, joins, ordering/top-N, scoped reshape/window/index, "
            "materialization, declared sinks, deterministic blockers, and no fallback"
        ),
        shared_runtime_path=(
            "front-door expression -> ShardLoom semantic profile -> direct native source binding/native "
            "Vortex unified plan -> primitive/provider/profile/sink capillaries"
        ),
        parity_status="equivalent_admitted_scope",
        performance_equivalence_status="same_vortex_middle_no_benchmark_claim",
        runtime_execution=True,
        data_read=True,
        write_io=True,
        materialization_required=True,
        required_evidence=(
            "vortex_input_normalization_boundary",
            "documented_sql_subset_coverage",
            "dataframe_method_capability_matrix",
            "expression_kernel_registry",
            "typed_plan_transform_contract",
            "callable_effect_policy_blockers",
            "semantic_conformance_suite",
            "front_door_equivalence_tests",
            "deterministic_future_contract_classification",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "ShardLoom admits the documented local SQL/Python/DataFrame-style subset through "
            "the shared Vortex-normalized runtime family with deterministic diagnostics and "
            "fallback disabled. This row does not claim broad pandas/Polars compatibility, "
            "ANSI SQL compliance, arbitrary Python callable execution, untyped UDF execution, "
            "external effects, hidden materialization, object-store/table production behavior, "
            "or benchmarked front-door performance equivalence."
        ),
    ),
    _front_door_row(
        "performance_equivalence",
        "SQL, Python, and DataFrame front-door route-equivalence evidence",
        "global_runtime_supported",
        runtime_gap_status="admitted_scope",
        sql_surface="equivalent local scenario workload rows with SQL surface strings and shared native Vortex route evidence",
        python_surface="equivalent local scenario workload rows with Python surface strings and shared native Vortex route evidence",
        dataframe_surface="equivalent local scenario workload rows with DataFrame-style surface strings and shared native Vortex route evidence",
        shared_runtime_path="front-door surface -> native_vortex_unified_plan local route-equivalence artifact",
        parity_status="equivalent_admitted_scope",
        performance_equivalence_status="local_front_door_equivalence_evidence_no_benchmark_claim",
        runtime_execution=True,
        data_read=True,
        required_evidence=(
            "vortex_input_normalization_boundary",
            "front_door_equivalent_workload_manifest",
            "front_door_performance_equivalence_artifact",
            "correctness_digest_parity_across_front_doors",
            "runtime_execution_certificates_for_each_front_door",
            "no_fallback_evidence",
        ),
        claim_boundary=(
            "Scoped local SQL/Python/DataFrame front-door equivalence evidence is published for "
            "the v1 benchmark scenario set with the same Vortex-normalized route boundary and "
            "fallback disabled. This is still not a public performance, production, superiority, "
            "or Spark-replacement claim."
        ),
    ),
)


USER_ROUTE_CAPABILITY_ROWS: tuple[UserRouteCapabilityRow, ...] = (
    _user_route(
        "native_vortex_query",
        "ShardLoom Native Query",
        "declared_input_or_source_free",
        input_examples=(
            "orders.csv", "events.jsonl", "data.parquet", "data.arrow", "data.avro",
            "data.orc", "data.vortex", "from_rows([...])", "SELECT 1 AS id",
        ),
        front_doors=_ALL_USER_FRONT_DOORS,
        desired_outputs=(
            "complete_typed_rows", "python_objects", "pandas_optional", "arrow_optional",
            "numpy_optional", "native_vortex_output", "compatibility_output", "fanout",
        ),
        recommended_user_surface="ctx.read(path).select(...).collect() or ctx.sql(statement).write_*()",
        start_state="declared_input_or_source_free",
        vortex_normalization_point=PUBLIC_ROUTE_REUSE_MATRIX_SPINE,
        source_route="declared native input adapters",
        preparation_route="native source admission or optional explicit vortex-prepare",
        execution_mode="native_vortex",
        execution_route="run -> shared native planner and operators",
        output_route="complete typed result or committed requested output",
        evidence_route="native plan, execution certificate, Native I/O, result schema and sink evidence",
        materialization_decode_boundary="native encoded execution until the requested bounded result or sink requires materialization",
        route_runtime_status="global_runtime_supported",
        route_comparable_to_external_end_to_end=True,
        owner="shared_native_workflow",
        required_evidence=(
            "native_vortex_plan_route_family", "native_vortex_operation_family",
            "public_workflow_fallback_attempted", "public_workflow_external_engine_invoked",
        ),
        claim_boundary=(
            "Admitted declarations execute through the shared Vortex-native engine. "
            "Unsupported semantics fail explicitly. Input formats and wrappers do not select "
            "separate execution engines; capability discovery is not performance evidence."
        ),
    ),
    _user_route(
        "object_store_lakehouse_runtime",
        "ShardLoom Object-Store And Lakehouse Runtime Expansion",
        "object_store_lakehouse_catalog",
        input_examples=("s3://bucket/table", "Iceberg table", "Delta-compatible table"),
        front_doors=("SQL", "Python", "DataFrame", "context", "session", "CLI"),
        desired_outputs=("remote_result", "table_commit", "native_vortex_output", "compatibility_output"),
        recommended_user_surface="local object-store/table fixture helpers today; real cloud/catalog helpers after credential, commit, and recovery evidence lands",
        start_state="remote_or_table_source",
        vortex_normalization_point="local fixture table/object-store routes are Vortex-normalized; real cloud/catalog source requires external environment proof",
        source_route="local-emulator object-store and local table-manifest fixtures; production object-store/table source gated",
        preparation_route="local fixture preparation or deterministic external-environment diagnostic",
        execution_mode="external_environment_gate_pending",
        execution_route="local fixture routes supported; real object-store/table/catalog commit, rollback, retry, and recovery gated",
        output_route="local fixture evidence or deterministic external production gate",
        evidence_route="local fixture evidence today; credential policy, table/runtime, commit/recovery proof pending external environment",
        materialization_decode_boundary="remote output transfer and table commit boundaries must be explicit",
        route_runtime_status="external_environment_gate_pending",
        route_comparable_to_external_end_to_end=False,
        owner="GAR-RUNTIME-IMPL-6D:last_order.object_store_lakehouse_catalog",
        blocker_id="cg9.cg10.cg21.production_io_front_door_missing",
        required_evidence=(
            "vortex_input_normalization_boundary",
            "object_store_runtime",
            "credential_policy",
            "catalog_table_runtime",
            "commit_protocol",
            "retry_recovery_evidence",
        ),
        claim_boundary=(
            "Object-store, lakehouse/table, catalog, commit, rollback, and remote result "
            "delivery remain runtime-expansion work and cannot be claimed from local smokes."
        ),
    ),
)


def _etl_workflow_row(
    workflow_id: str,
    title: str,
    status: str,
    execution_mode: str,
    engine_mode: str,
    *,
    inputs: Sequence[str],
    outputs: Sequence[str],
    evidence_fields: Sequence[str],
    blocker_id: str | None = None,
    runtime_execution: bool = False,
    data_read: bool = False,
    write_io: bool = False,
    object_store_io: bool = False,
    table_runtime: bool = False,
    claim_boundary: str,
) -> ETLWorkflowCapabilityRow:
    return ETLWorkflowCapabilityRow(
        workflow_id=workflow_id,
        title=title,
        status=status,
        execution_mode=execution_mode,
        engine_mode=engine_mode,
        inputs=tuple(inputs),
        outputs=tuple(outputs),
        evidence_fields=tuple(evidence_fields),
        blocker_id=blocker_id,
        claim_gate_status="not_claim_grade",
        runtime_execution=runtime_execution,
        data_read=data_read,
        write_io=write_io,
        object_store_io=object_store_io,
        table_runtime=table_runtime,
        production_claim_allowed=False,
        fallback_attempted=False,
        external_engine_invoked=False,
        claim_boundary=claim_boundary,
    )
_LOCAL_TECHNICAL_PREVIEW_BOUNDARY = (
    "Scoped local technical-preview evidence only; not production ETL, broad SQL/DataFrame, "
    "object-store/lakehouse, Foundry, package, performance, or Spark-displacement proof."
)
_REPORT_ONLY_WORKFLOW_BOUNDARY = (
    "Report-only workflow posture; inspectable diagnostics do not authorize runtime support."
)
_BLOCKED_WORKFLOW_BOUNDARY = (
    "Blocked until global runtime, correctness, certificate, Native I/O, policy, and no-fallback "
    "evidence exists."
)

ETL_WORKFLOW_CAPABILITY_ROWS: tuple[ETLWorkflowCapabilityRow, ...] = (
    _etl_workflow_row(
        "first_10_minutes_local_smoke",
        "First 10 minutes local smoke",
        "ready_local",
        "no_dataset_smoke",
        "batch_status",
        inputs=("none",),
        outputs=("status_report", "capabilities_report", "smoke_report"),
        evidence_fields=("fallback_attempted=false", "external_engine_invoked=false"),
        claim_boundary=_LOCAL_TECHNICAL_PREVIEW_BOUNDARY,
    ),
    _etl_workflow_row(
        "local_csv_parquet_certified_workload",
        "Local CSV/Parquet certified workload",
        "smoke_supported",
        "compatibility_import_certified",
        "batch",
        inputs=("local_csv", "local_parquet"),
        outputs=("local_vortex_artifact", "result_sink_evidence"),
        evidence_fields=("execution_certificate", "native_io_certificate", "claim_gate_status"),
        runtime_execution=True,
        data_read=True,
        write_io=True,
        claim_boundary=_LOCAL_TECHNICAL_PREVIEW_BOUNDARY,
    ),
    _etl_workflow_row(
        "prepared_native_vortex_batch_smoke",
        "Prepared/native Vortex batch smoke",
        "smoke_supported",
        "prepared_vortex/native_vortex",
        "batch",
        inputs=("prepared_vortex_artifact", "native_vortex_fixture"),
        outputs=("prepared_native_timing_rows", "source_backed_scan_evidence"),
        evidence_fields=("source_backed_scan_used", "source_state_reuse_hit", "claim_gate_status"),
        runtime_execution=True,
        data_read=True,
        claim_boundary=_LOCAL_TECHNICAL_PREVIEW_BOUNDARY,
    ),
    _etl_workflow_row(
        "source_free_user_rows_jsonl_csv",
        "Source-free user rows JSONL/CSV",
        "smoke_supported",
        "source_free_generated_output",
        "batch",
        inputs=("python_rows",),
        outputs=("local_jsonl_or_csv_output", "generated_source_certificate"),
        evidence_fields=("input_dataset_count=0", "generated_source_created=true"),
        runtime_execution=True,
        write_io=True,
        claim_boundary=_LOCAL_TECHNICAL_PREVIEW_BOUNDARY,
    ),
    _etl_workflow_row(
        "source_free_range_jsonl_csv",
        "Source-free range JSONL/CSV",
        "smoke_supported",
        "source_free_generated_output",
        "batch",
        inputs=("range_generator",),
        outputs=("local_jsonl_or_csv_output", "generated_source_certificate"),
        evidence_fields=("generated_source_kind=range", "output_native_io_certificate_status"),
        runtime_execution=True,
        write_io=True,
        claim_boundary=_LOCAL_TECHNICAL_PREVIEW_BOUNDARY,
    ),
    _etl_workflow_row(
        "source_free_literal_table_jsonl_csv",
        "Source-free literal table JSONL/CSV",
        "smoke_supported",
        "source_free_generated_output",
        "batch",
        inputs=("literal_table_rows",),
        outputs=("local_jsonl_or_csv_output", "generated_source_certificate"),
        evidence_fields=("generated_source_kind=literal_table", "output_native_io_certificate_status"),
        runtime_execution=True,
        write_io=True,
        claim_boundary=_LOCAL_TECHNICAL_PREVIEW_BOUNDARY,
    ),
    _etl_workflow_row(
        "source_free_calendar_jsonl_csv",
        "Source-free calendar JSONL/CSV",
        "smoke_supported",
        "source_free_generated_output",
        "batch",
        inputs=("calendar_generator",),
        outputs=("local_jsonl_or_csv_output", "generated_source_certificate"),
        evidence_fields=("generated_source_kind=calendar", "output_native_io_certificate_status"),
        runtime_execution=True,
        write_io=True,
        claim_boundary=_LOCAL_TECHNICAL_PREVIEW_BOUNDARY,
    ),
    _etl_workflow_row(
        "dirty_csv_fixture",
        "Dirty CSV fixture",
        "smoke_supported",
        "compatibility_import_certified",
        "batch",
        inputs=("dirty_csv_fixture",),
        outputs=("benchmark_evidence_rows",),
        evidence_fields=("source_metadata_snapshot_status", "claim_gate_status"),
        runtime_execution=True,
        data_read=True,
        claim_boundary=_LOCAL_TECHNICAL_PREVIEW_BOUNDARY,
    ),
    _etl_workflow_row(
        "nested_json_fixture",
        "Nested JSON fixture",
        "smoke_supported",
        "compatibility_import_certified",
        "batch",
        inputs=("nested_json_fixture",),
        outputs=("benchmark_evidence_rows",),
        evidence_fields=("scenario_family", "materialization_boundary", "claim_gate_status"),
        runtime_execution=True,
        data_read=True,
        claim_boundary=_LOCAL_TECHNICAL_PREVIEW_BOUNDARY,
    ),
    _etl_workflow_row(
        "cdc_overlay_fixture",
        "CDC overlay fixture",
        "smoke_supported",
        "compatibility_import_certified",
        "batch",
        inputs=("base_fixture", "append_delta_fixture"),
        outputs=("local_cdc_overlay_evidence",),
        evidence_fields=("cdc_overlay_status", "claim_gate_status"),
        runtime_execution=True,
        data_read=True,
        claim_boundary=_LOCAL_TECHNICAL_PREVIEW_BOUNDARY,
    ),
    _etl_workflow_row(
        "sql_dataframe_capability_posture",
        "SQL/DataFrame capability posture",
        "report_only",
        "report_only",
        "none",
        inputs=("sql_text", "dataframe_api_request"),
        outputs=("capability_report", "deterministic_unsupported_diagnostics"),
        evidence_fields=("support_status=report_only", "claim_gate_status=not_claim_grade"),
        blocker_id="cg21.workflow.sql.frontend_unsupported",
        claim_boundary=_REPORT_ONLY_WORKFLOW_BOUNDARY,
    ),
    _etl_workflow_row(
        "data_quality_api",
        "Data-quality API posture",
        "report_only",
        "report_only",
        "none",
        inputs=("data_quality_rule",),
        outputs=("deterministic_unsupported_diagnostics",),
        evidence_fields=("data_quality_report", "claim_gate_status=not_claim_grade"),
        blocker_id="cg21.workflow.data_quality.checks_unsupported",
        claim_boundary=_REPORT_ONLY_WORKFLOW_BOUNDARY,
    ),
    _etl_workflow_row(
        "object_store_runtime",
        "Object-store runtime",
        "blocked",
        "report_only_blocked",
        "none",
        inputs=("s3_uri", "gcs_uri", "adls_uri"),
        outputs=("object_store_plan", "deterministic_blocker"),
        evidence_fields=("object_store_io=false", "credential_policy_status"),
        blocker_id="cg21.workflow.object_store_read.runtime_unsupported",
        claim_boundary=_BLOCKED_WORKFLOW_BOUNDARY,
    ),
    _etl_workflow_row(
        "table_lakehouse_runtime",
        "Table/lakehouse runtime",
        "blocked",
        "report_only_blocked",
        "none",
        inputs=("iceberg_table", "delta_table", "hudi_table"),
        outputs=("table_compatibility_matrix", "deterministic_blocker"),
        evidence_fields=("table_scan_status", "commit_protocol_status"),
        blocker_id="gar-0033.table_lakehouse_runtime_blocked",
        claim_boundary=_BLOCKED_WORKFLOW_BOUNDARY,
    ),
    _etl_workflow_row(
        "production_etl_certification",
        "Production ETL certification",
        "blocked",
        "report_only_blocked",
        "none",
        inputs=("production_workload",),
        outputs=("claim_gate_blocker",),
        evidence_fields=("release_gate_status", "workload_certification_dossier"),
        blocker_id="gar-0033.production_etl_certification_blocked",
        claim_boundary=_BLOCKED_WORKFLOW_BOUNDARY,
    ),
)
