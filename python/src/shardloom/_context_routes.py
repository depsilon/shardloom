# SPDX-License-Identifier: Apache-2.0
"""Workflow, source and sink capabilities for public routes."""

from __future__ import annotations

from typing import Mapping

from ._compat import dataclass
from ._context_capabilities import CapabilityView, DataFrameMethodCapability


V1_FRONT_DOOR_SCOPE_DOCUMENT = "docs/architecture/v1-front-door-runtime-scope.md"
V1_FRONT_DOOR_SUPPORTED_PARITY_ROW_IDS = (
    "local_file_filter_project_limit",
    "local_file_join_aggregate_sort_window",
    "generated_source_output",
    "schema_quality_preview",
    "local_vortex_primitive_runtime",
    "typed_nested_compatibility_sink",
    "native_vortex_general_runtime",
    "decoded_materialization_interop",
    "arbitrary_sql_python_dataframe_breadth",
    "performance_equivalence",
)
V1_FRONT_DOOR_PENDING_PARITY_ROW_IDS = (
    "object_store_lakehouse_catalog",
)
V1_FRONT_DOOR_EXAMPLE_SCENARIO_IDS = (
    "selective_filter",
    "filter_projection_limit",
    "group_by_aggregation",
    "hash_join",
    "global_top_n",
    "clean_cast_filter_write",
    "malformed_timestamp_cast",
    "null_heavy_aggregate",
    "nested_json_field_scan",
)
V1_FRONT_DOOR_EXPECTED_ERROR_SCENARIO_IDS: tuple[str, ...] = ()
V1_VORTEX_RUNTIME_SCOPE_DOCUMENT = "docs/architecture/v1-vortex-runtime-scope.md"
V1_VORTEX_SUPPORTED_STARTING_STATES = (
    "native_local_vortex_file",
    "prepared_local_vortex_state",
    "prepared_compatibility_artifact",
    "generated_local_vortex_artifact",
)
V1_VORTEX_SUPPORTED_PRIMITIVE_ROUTE_IDS = (
    "vortex_count_all",
    "vortex_count_where",
    "vortex_filter_collect",
    "vortex_filter_limit_collect",
    "vortex_project_collect",
    "vortex_project_limit_collect",
    "vortex_select_star_limit_collect",
    "vortex_tail_collect",
    "vortex_sample_collect",
    "vortex_filter_project_collect",
    "vortex_filter_project_limit_collect",
)
V1_VORTEX_SUPPORTED_BENCHMARK_SCENARIO_IDS = (
    "selective_filter",
    "filter_projection_limit",
    "group_by_aggregation",
    "multi_key_group_by",
    "join_aggregate",
    "sort_top_k",
    "row_number_window",
    "top_n_per_group",
    "clean_cast_filter_write",
    "malformed_timestamp_cast",
    "partition_pruning",
    "many_small_files_scan",
    "null_heavy_aggregate",
    "high_cardinality_string_group_distinct",
    "nested_json_field_scan",
    "small_change_over_large_base",
)
V1_VORTEX_UNSUPPORTED_BOUNDARY_IDS = (
    "object_store_vortex_io",
    "table_catalog_vortex_io",
    "generalized_source_sink_api",
    "broad_vortex_sql_dataframe_parity",
    "nested_complex_dtype_general_vortex",
    "vector_device_gpu_vortex_runtime",
)
V1_VORTEX_FEATURE_PROFILE_DECISION = (
    "feature_gated_local_vortex_runtime: upstream Vortex remains outside the default lightweight "
    "build, while v1 admits feature-gated local primitive, prepared-state, compatibility-import, "
    "and generated-artifact Vortex routes with explicit package/install docs and CI feature checks."
)
V1_SOURCE_PREPARED_STATE_SCOPE_DOCUMENT = (
    "docs/architecture/v1-source-prepared-state-scope.md"
)
V1_SOURCE_PREPARED_CANONICAL_ROUTE = (
    "declared input or source-free expression -> native Vortex admission -> "
    "native_vortex_unified_plan -> typed result or declared sink"
)

V1_SOURCE_PREPARED_SUPPORTED_INPUT_FORMATS = (
    "csv", "tsv", "json", "jsonl", "parquet", "arrow-ipc", "avro", "orc",
)
V1_SOURCE_PREPARED_ROUTE_IDS = ("native_vortex_query",)


V1_SOURCE_PREPARED_INVALIDATION_CASE_IDS = (
    "first_request", "same_source_same_declaration", "source_changed",
    "memory_declaration_changed", "resource_policy_changed", "missing_artifact",
    "artifact_changed",
)
V1_SOURCE_PREPARED_GOLDEN_FIXTURE_PATHS = (
    "docs/architecture/fixtures/v1-source-prepared-state/source-state-golden.json",
    "docs/architecture/fixtures/v1-source-prepared-state/vortex-prepared-state-golden.json",
    "docs/architecture/fixtures/v1-source-prepared-state/reuse-invalidation-matrix.json",
)
V1_SOURCE_PREPARED_REQUIRED_RUNTIME_FIELDS = (
    "native_vortex_plan_route_family", "native_vortex_operation_family",
    "public_workflow_fallback_attempted", "public_workflow_external_engine_invoked",
)
V1_SOURCE_PREPARED_UNSUPPORTED_BOUNDARY_IDS = (
    "global_hidden_cache",
    "external_cache_service",
    "object_store_prepared_state_reuse",
    "table_catalog_prepared_state_reuse",
    "broad_non_local_preparation",
)
PUBLIC_ROUTE_REUSE_MATRIX_SPINE = (
    "declared input or source-free expression -> native Vortex admission -> "
    "native_vortex_unified_plan -> typed result or declared sink"
)

PUBLIC_ROUTE_REUSE_MATRIX_SCHEMA_VERSION = (
    "shardloom.public_route_reuse_matrix.v1"
)
PUBLIC_ROUTE_REUSE_MATRIX_REQUIRED_ROW_IDS = (
    "filter_project_limit", "group_aggregate", "join", "ordered_rows", "distinct",
    "string_expressions", "casts_and_nulls", "declared_sinks", "memory_and_source_free",
)
V1_LOCAL_OUTPUT_SINK_SCOPE_DOCUMENT = (
    "docs/architecture/v1-local-output-sink-scope.md"
)
V1_LOCAL_OUTPUT_SINK_SUPPORTED_OUTPUT_FORMATS = (
    "json",
    "jsonl",
    "csv",
    "parquet",
    "arrow-ipc",
    "avro",
    "orc",
    "vortex",
)
V1_LOCAL_OUTPUT_SINK_DEFAULT_OUTPUT_FORMATS = ("jsonl", "csv", "json")
V1_LOCAL_OUTPUT_SINK_FEATURE_GATED_OUTPUT_FORMATS = (
    "parquet",
    "arrow-ipc",
    "avro",
    "orc",
    "vortex",
)
V1_LOCAL_OUTPUT_SINK_USER_WRITE_METHODS = (
    "write",
    "write_json",
    "write_jsonl",
    "write_csv",
    "write_parquet",
    "write_arrow_ipc",
    "write_avro",
    "write_orc",
    "write_vortex",
    "fanout",
)
V1_LOCAL_OUTPUT_SINK_ROUTE_IDS = ("native_vortex_query",)
V1_LOCAL_OUTPUT_SINK_WRITE_POLICY_IDS = (
    "error_if_exists_by_default",
    "explicit_allow_overwrite",
    "append_mode_unsupported",
    "atomic_rename_same_directory",
    "partial_write_cleanup_reported",
)
V1_LOCAL_OUTPUT_SINK_GOLDEN_FIXTURE_PATHS = (
    "docs/architecture/fixtures/v1-local-output-sink/output-scope-golden.json",
    "docs/architecture/fixtures/v1-local-output-sink/output-policy-matrix.json",
    "docs/architecture/fixtures/v1-local-output-sink/output-evidence-fields-golden.json",
)
V1_LOCAL_OUTPUT_SINK_REQUIRED_RUNTIME_FIELDS = (
    "native_vortex_result_export_format",
    "native_vortex_result_export_path",
    "native_vortex_result_export_rows_written",
    "native_vortex_result_export_projected_columns",
    "native_vortex_result_export_target_count",
    "native_vortex_result_export_all_targets_committed",
    "native_vortex_result_export_fanout_atomicity_contract",
    "native_vortex_result_export_partial_write_cleanup_status",
    "native_vortex_result_export_target_fidelity_statuses",
    "typed_sink_contract",
    "decode_materialization_boundary",
    "local_primitive_native_io_certificate_emitted",
    "public_workflow_fallback_attempted",
    "public_workflow_external_engine_invoked",
)
V1_LOCAL_OUTPUT_SINK_UNSUPPORTED_BOUNDARY_IDS = (
    "append_mode",
    "object_store_output_paths",
    "table_catalog_writes",
    "iceberg_delta_transactions",
    "remote_uri_sinks",
    "broad_nested_complex_sink_shapes",
)


@dataclass(frozen=True, slots=True)
class UserSurfaceGraduationRow:
    """Graduation posture for one CLI/Python user-surface workflow family."""

    row_id: str
    surface_kind: str
    surface: str
    graduation_posture: str
    support_state: str
    cli_commands: tuple[str, ...]
    context_methods: tuple[str, ...]
    client_methods: tuple[str, ...]
    runtime_route: str
    promotion_criteria: str
    evidence_refs: tuple[str, ...]
    claim_boundary: str
    fallback_attempted: bool = False
    external_engine_invoked: bool = False

    @property
    def no_fallback_no_external_engine(self) -> bool:
        """Whether this row preserves the no-fallback/no-external-engine boundary."""

        return not self.fallback_attempted and not self.external_engine_invoked

    @property
    def high_level_context(self) -> bool:
        """Whether the row is promoted to the high-level context surface."""

        return self.graduation_posture == "high_level_context"


@dataclass(frozen=True, slots=True)
class UserSurfaceGraduationMatrix:
    """Single-source user-surface graduation posture for context/client workflows."""

    rows: tuple[UserSurfaceGraduationRow, ...]

    @property
    def schema_version(self) -> str:
        """Return the graduation matrix schema version."""

        return "shardloom.user_surface_graduation_matrix.v1"

    @property
    def posture_vocabulary(self) -> tuple[str, ...]:
        """Return the allowed graduation posture vocabulary."""

        return (
            "high_level_context",
            "client_only",
            "diagnostic_only",
            "feature_gated",
            "not_user_facing",
        )

    @property
    def row_order(self) -> tuple[str, ...]:
        """Return row ids in stable matrix order."""

        return tuple(row.row_id for row in self.rows)

    @property
    def posture_counts(self) -> Mapping[str, int]:
        """Return row counts by graduation posture."""

        counts = {posture: 0 for posture in self.posture_vocabulary}
        for row in self.rows:
            counts[row.graduation_posture] = counts.get(row.graduation_posture, 0) + 1
        return counts

    @property
    def context_method_order(self) -> tuple[str, ...]:
        """Return every public context method covered by this matrix."""

        methods: list[str] = []
        for row in self.rows:
            for method in row.context_methods:
                if method not in methods:
                    methods.append(method)
        return tuple(methods)

    @property
    def client_method_order(self) -> tuple[str, ...]:
        """Return every public client method covered by this matrix."""

        methods: list[str] = []
        for row in self.rows:
            for method in row.client_methods:
                if method not in methods:
                    methods.append(method)
        return tuple(methods)

    @property
    def high_level_context_rows(self) -> tuple[UserSurfaceGraduationRow, ...]:
        """Return rows promoted to high-level context helpers."""

        return tuple(row for row in self.rows if row.high_level_context)

    @property
    def all_rows_have_allowed_posture(self) -> bool:
        """Whether all rows use the declared posture vocabulary."""

        vocabulary = set(self.posture_vocabulary)
        return all(row.graduation_posture in vocabulary for row in self.rows)

    @property
    def all_high_level_rows_have_runtime_evidence(self) -> bool:
        """Whether high-level rows name runtime routes and evidence refs."""

        return all(
            bool(row.runtime_route.strip()) and bool(row.evidence_refs)
            for row in self.high_level_context_rows
        )

    @property
    def all_no_fallback_no_external_engine(self) -> bool:
        """Whether every row preserves the no-fallback/no-external-engine boundary."""

        return all(row.no_fallback_no_external_engine for row in self.rows)


@dataclass(frozen=True, slots=True)
class FrontDoorParityRow:
    """SQL/Python/DataFrame parity posture for one user-facing workflow family."""

    row_id: str
    workflow: str
    support_status: str
    runtime_gap_status: str
    sql_surface: str
    python_surface: str
    dataframe_surface: str
    shared_runtime_path: str
    parity_status: str
    performance_equivalence_status: str
    runtime_execution: bool
    data_read: bool
    write_io: bool
    materialization_required: bool
    fallback_attempted: bool
    external_engine_invoked: bool
    blocker_id: str | None
    required_evidence: tuple[str, ...]
    claim_boundary: str

    @property
    def equivalent_admitted_scope(self) -> bool:
        """Whether this row is admitted across front doors for its declared scope."""

        return self.parity_status == "equivalent_admitted_scope"

    @property
    def broad_gap(self) -> bool:
        """Whether this row names a remaining blocker for the broad user goal."""

        return self.blocker_id is not None

    @property
    def precise_runtime_gap(self) -> bool:
        """Whether broad-gap rows avoid generic unsupported/blocked posture."""

        generic = {"unsupported", "blocked", "not_complete", "not complete"}
        return self.runtime_gap_status not in generic

    @property
    def no_fallback_no_external_engine(self) -> bool:
        """Whether parity inspection preserves the no-fallback boundary."""

        return not self.fallback_attempted and not self.external_engine_invoked


@dataclass(frozen=True, slots=True)
class FrontDoorParityMatrix:
    """Report-only parity matrix for SQL, Python, and DataFrame front doors."""

    rows: tuple[FrontDoorParityRow, ...]

    @property
    def schema_version(self) -> str:
        """Return the parity matrix schema version."""

        return "shardloom.front_door_parity_matrix.v1"

    @property
    def row_order(self) -> tuple[str, ...]:
        """Return row ids in stable matrix order."""

        return tuple(row.row_id for row in self.rows)

    @property
    def v1_scope_document(self) -> str:
        """Return the canonical v1 front-door scope document path."""

        return V1_FRONT_DOOR_SCOPE_DOCUMENT

    @property
    def v1_supported_row_ids(self) -> tuple[str, ...]:
        """Return parity row ids included in the scoped v1 front door."""

        return V1_FRONT_DOOR_SUPPORTED_PARITY_ROW_IDS

    @property
    def v1_pending_row_ids(self) -> tuple[str, ...]:
        """Return broad front-door rows that remain outside the v1 support claim."""

        return V1_FRONT_DOOR_PENDING_PARITY_ROW_IDS

    @property
    def v1_example_scenario_ids(self) -> tuple[str, ...]:
        """Return executable local Python benchmark-scenario examples for v1."""

        return V1_FRONT_DOOR_EXAMPLE_SCENARIO_IDS

    @property
    def v1_expected_error_scenario_ids(self) -> tuple[str, ...]:
        """Return examples that succeed by failing closed with no fallback."""

        return V1_FRONT_DOOR_EXPECTED_ERROR_SCENARIO_IDS

    @property
    def admitted_rows(self) -> tuple[FrontDoorParityRow, ...]:
        """Return rows with scoped cross-front-door parity."""

        return tuple(row for row in self.rows if row.equivalent_admitted_scope)

    @property
    def broad_gap_rows(self) -> tuple[FrontDoorParityRow, ...]:
        """Return rows still blocking broad SQL/Python/DataFrame parity."""

        return tuple(row for row in self.rows if row.broad_gap)

    @property
    def runtime_gap_status_counts(self) -> Mapping[str, int]:
        """Return runtime gap status counts in deterministic insertion order."""

        counts: dict[str, int] = {}
        for row in self.rows:
            counts[row.runtime_gap_status] = counts.get(row.runtime_gap_status, 0) + 1
        return counts

    @property
    def all_broad_gaps_have_precise_runtime_status(self) -> bool:
        """Whether broad gaps avoid generic unsupported/blocked labels."""

        return all(row.precise_runtime_gap for row in self.broad_gap_rows)

    @property
    def all_no_fallback_no_external_engine(self) -> bool:
        """Whether every row preserves the no-fallback/no-external-engine boundary."""

        return all(row.no_fallback_no_external_engine for row in self.rows)

    @property
    def scoped_local_front_door_parity_supported(self) -> bool:
        """Whether the currently admitted local workflow families have parity."""

        required = set(V1_FRONT_DOOR_SUPPORTED_PARITY_ROW_IDS)
        admitted = {row.row_id for row in self.admitted_rows}
        return required.issubset(admitted)

    @property
    def v1_scope_ready(self) -> bool:
        """Whether v1 supported rows are admitted and broad gaps stay explicit."""

        admitted = {row.row_id for row in self.admitted_rows}
        pending = {
            row.row_id
            for row in self.rows
            if row.row_id in V1_FRONT_DOOR_PENDING_PARITY_ROW_IDS
            and not row.equivalent_admitted_scope
        }
        return (
            set(V1_FRONT_DOOR_SUPPORTED_PARITY_ROW_IDS).issubset(admitted)
            and set(V1_FRONT_DOOR_PENDING_PARITY_ROW_IDS).issubset(pending)
            and self.all_no_fallback_no_external_engine
        )

    @property
    def flexible_anything_claim_allowed(self) -> bool:
        """Whether broad arbitrary SQL/Python/DataFrame parity can be claimed."""

        return False

    @property
    def performance_equivalence_claim_allowed(self) -> bool:
        """Whether cross-front-door performance equivalence can be claimed."""

        return False

    def row(self, row_id: str) -> FrontDoorParityRow:
        """Return one parity row by id."""

        normalized = row_id.strip()
        for row in self.rows:
            if row.row_id == normalized:
                return row
        raise KeyError(f"front-door parity row {row_id!r} is not in the matrix")


@dataclass(frozen=True, slots=True)
class FrontDoorSemanticSurfaceRow:
    """Semantic-family claim row for Python/DataFrame-style and SQL front doors."""

    row_id: str
    surface: str
    semantic_family: str
    admitted_scope: str
    unsupported_scope: str
    deterministic_blockers: bool
    fallback_attempted: bool
    external_engine_invoked: bool
    required_evidence: tuple[str, ...]
    claim_boundary: str

    @property
    def no_fallback_no_external_engine(self) -> bool:
        """Whether this semantic row preserves the no-fallback boundary."""

        return not self.fallback_attempted and not self.external_engine_invoked


@dataclass(frozen=True, slots=True)
class FrontDoorSemanticSurfaceMatrix:
    """Scoped semantic-surface matrix for Python/DataFrame-style and SQL claims."""

    rows: tuple[FrontDoorSemanticSurfaceRow, ...]

    @property
    def schema_version(self) -> str:
        """Return the semantic-surface matrix schema version."""

        return "shardloom.front_door_semantic_surface_matrix.v1"

    @property
    def dataframe_claim_statement(self) -> str:
        """Return the allowed public Python/DataFrame-style claim statement."""

        return (
            "ShardLoom exposes a familiar Python/DataFrame-style front door that lowers admitted "
            "operations into ShardLoom-native/Vortex-native routes. Non-admitted pandas/Polars-style "
            "behavior returns deterministic diagnostics with fallback_attempted=false and "
            "external_engine_invoked=false."
        )

    @property
    def dataframe_subset_claim_statement(self) -> str:
        """Return the scoped subset claim for pandas/Polars-style operations."""

        return (
            "ShardLoom supports a documented subset of pandas/Polars-style DataFrame operations "
            "with equivalent semantics for admitted operations, deterministic blockers for "
            "non-admitted operations, and no fallback execution into pandas, Polars, DuckDB, "
            "Spark, DataFusion, or another engine."
        )

    @property
    def sql_claim_statement(self) -> str:
        """Return the allowed public SQL semantic claim statement."""

        return (
            "ShardLoom supports a documented SQL-standard-inspired SELECT-query subset for "
            "admitted local and Vortex-native routes, with documented deviations, deterministic "
            "blockers for non-admitted syntax or semantics, and no external query-engine fallback."
        )

    @property
    def pandas_compatible_claim_allowed(self) -> bool:
        """Whether broad pandas compatibility may be claimed."""

        return False

    @property
    def polars_compatible_claim_allowed(self) -> bool:
        """Whether broad Polars compatibility may be claimed."""

        return False

    @property
    def broad_dataframe_compatible_claim_allowed(self) -> bool:
        """Whether broad DataFrame compatibility may be claimed."""

        return False

    @property
    def ansi_sql_compliant_claim_allowed(self) -> bool:
        """Whether broad SQL-standard/ANSI-style compliance may be claimed."""

        return False

    @property
    def row_order(self) -> tuple[str, ...]:
        """Return semantic row ids in stable order."""

        return tuple(row.row_id for row in self.rows)

    @property
    def dataframe_row_ids(self) -> tuple[str, ...]:
        """Return Python/DataFrame-style semantic row ids."""

        return tuple(row.row_id for row in self.rows if row.surface == "dataframe")

    @property
    def sql_row_ids(self) -> tuple[str, ...]:
        """Return SQL semantic row ids."""

        return tuple(row.row_id for row in self.rows if row.surface == "sql")

    @property
    def shared_row_ids(self) -> tuple[str, ...]:
        """Return shared semantic row ids."""

        return tuple(row.row_id for row in self.rows if row.surface == "shared")

    @property
    def all_no_fallback_no_external_engine(self) -> bool:
        """Whether every semantic row preserves no fallback and no external engine."""

        return all(row.no_fallback_no_external_engine for row in self.rows)

    @property
    def all_deterministic_blockers(self) -> bool:
        """Whether every row requires deterministic blockers for unsupported shapes."""

        return all(row.deterministic_blockers for row in self.rows)

    def row(self, row_id: str) -> FrontDoorSemanticSurfaceRow:
        """Return one semantic-surface row by id."""

        normalized = row_id.strip()
        for row in self.rows:
            if row.row_id == normalized:
                return row
        raise KeyError(f"front-door semantic row {row_id!r} is not in the matrix")


@dataclass(frozen=True, slots=True)
class UserRouteCapabilityRow:
    """User/agent route-selection row for one input/output workflow family."""

    route_id: str
    route_display_name: str
    input_family: str
    input_examples: tuple[str, ...]
    front_doors: tuple[str, ...]
    desired_outputs: tuple[str, ...]
    recommended_user_surface: str
    start_state: str
    vortex_normalization_point: str
    source_route: str
    preparation_route: str
    execution_mode: str
    execution_route: str
    output_route: str
    evidence_route: str
    materialization_decode_boundary: str
    nearest_runnable_route: str
    required_feature_gate: str
    runtime_blocker_code: str
    route_runtime_status: str
    route_comparable_to_external_end_to_end: bool
    fallback_attempted: bool
    external_engine_invoked: bool
    blocker_id: str | None
    owner: str
    required_evidence: tuple[str, ...]
    claim_gate_status: str
    performance_claim_allowed: bool
    production_claim_allowed: bool
    spark_replacement_claim_allowed: bool
    claim_boundary: str

    @property
    def no_fallback_no_external_engine(self) -> bool:
        """Whether the route preserves ShardLoom's no-fallback boundary."""

        return not self.fallback_attempted and not self.external_engine_invoked

    @property
    def runtime_supported(self) -> bool:
        """Whether the route is admitted for global runtime use."""

        return self.route_runtime_status in {
            "global_runtime_supported",
            "production_admitted_local_workflow",
        }


@dataclass(frozen=True, slots=True)
class PublicFrontDoorRouteRow:
    """A public declaration that executes through the shared native engine."""

    front_door_id: str
    owning_route_id: str
    input_family: str
    public_user_surface: str
    vortex_normalization_point: str
    execution_mode: str
    output_route: str
    required_evidence: tuple[str, ...]
    fallback_attempted: bool
    external_engine_invoked: bool
    claim_boundary: str

    @property
    def no_fallback_no_external_engine(self) -> bool:
        return not self.fallback_attempted and not self.external_engine_invoked


@dataclass(frozen=True, slots=True)
class PublicRouteReuseMatrixRow:
    """Shared execution owner and output contract for an operation family."""

    row_id: str
    operation_family: str
    public_surfaces: tuple[str, ...]
    source_variants: tuple[str, ...]
    primary_route_id: str
    shared_runtime_spine: str
    native_plan_route_family: str
    native_plan_payload_kind: str
    materialization_decode_boundary: str
    typed_result_or_sink_contract: str
    evidence_fields: tuple[str, ...]
    route_runtime_status: str
    fallback_attempted: bool
    external_engine_invoked: bool
    claim_boundary: str

    @property
    def no_fallback_no_external_engine(self) -> bool:
        return not self.fallback_attempted and not self.external_engine_invoked

    @property
    def uses_unified_native_plan(self) -> bool:
        return self.native_plan_route_family == "native_vortex_unified_plan"


@dataclass(frozen=True, slots=True)
class UserRouteCapabilityReport:
    """Side-effect-free route-selection report for users and LLM agents."""

    rows: tuple[UserRouteCapabilityRow, ...]

    @property
    def schema_version(self) -> str:
        """Return the report schema version."""

        return "shardloom.user_route_capability_report.v1"

    @property
    def report_id(self) -> str:
        """Return the stable report id."""

        return "gar-runtime-impl-6d.user_route_capability_report"

    @property
    def route_order(self) -> tuple[str, ...]:
        """Return route ids in stable route-selection order."""

        return tuple(row.route_id for row in self.rows)

    @property
    def v1_scope_document(self) -> str:
        """Return the canonical v1 front-door scope document path."""

        return V1_FRONT_DOOR_SCOPE_DOCUMENT

    @property
    def v1_example_scenario_ids(self) -> tuple[str, ...]:
        """Return executable local Python benchmark-scenario examples for v1."""

        return V1_FRONT_DOOR_EXAMPLE_SCENARIO_IDS

    @property
    def v1_expected_error_scenario_ids(self) -> tuple[str, ...]:
        """Return examples that succeed by failing closed with no fallback."""

        return V1_FRONT_DOOR_EXPECTED_ERROR_SCENARIO_IDS

    @property
    def claim_gate_status(self) -> str:
        """Return the route-report claim gate status."""

        return "not_claim_grade"

    @property
    def flexible_anything_claim_allowed(self) -> bool:
        """Whether broad arbitrary SQL/Python/DataFrame support can be claimed."""

        return False

    @property
    def performance_equivalence_claim_allowed(self) -> bool:
        """Whether front-door performance equivalence can be claimed."""

        return False

    @property
    def production_claim_allowed(self) -> bool:
        """Whether production readiness can be claimed from this route report."""

        return False

    @property
    def spark_replacement_claim_allowed(self) -> bool:
        """Whether Spark replacement can be claimed from this route report."""

        return False

    @property
    def all_no_fallback_no_external_engine(self) -> bool:
        """Whether every row preserves no fallback and no external engine invocation."""

        return all(row.no_fallback_no_external_engine for row in self.rows)

    @property
    def route_runtime_status_counts(self) -> Mapping[str, int]:
        """Return route runtime status counts in deterministic insertion order."""

        counts: dict[str, int] = {}
        for row in self.rows:
            counts[row.route_runtime_status] = counts.get(row.route_runtime_status, 0) + 1
        return counts

    @property
    def public_front_door_route_rows(self) -> tuple[PublicFrontDoorRouteRow, ...]:
        """Show input declarations, with one shared runtime and sink contract."""

        native = self.route("native_vortex_query")
        examples = (
            ("local_source_vortex_middle_front_door", "local_compat_file",
             "ctx.read_csv('fact.csv').select('id').limit(10).collect()"),
            ("native_vortex_front_door", "native_vortex_file",
             "ctx.read_vortex('fact.vortex').select('id').limit(10).collect()"),
            ("declared_memory_front_door", "declared_memory",
             "ctx.from_rows([{'id': 1}]).select('id').collect()"),
            ("source_free_sql_front_door", "source_free",
             "ctx.sql('SELECT 1 AS id').collect()"),
        )
        return tuple(
            PublicFrontDoorRouteRow(
                front_door_id=identifier,
                owning_route_id=native.route_id,
                input_family=family,
                public_user_surface=surface,
                vortex_normalization_point=native.vortex_normalization_point,
                execution_mode=native.execution_mode,
                output_route=native.output_route,
                required_evidence=native.required_evidence,
                fallback_attempted=False,
                external_engine_invoked=False,
                claim_boundary=native.claim_boundary,
            )
            for identifier, family, surface in examples
        )

    @property
    def v1_public_front_door_ids(self) -> tuple[str, ...]:
        """Return public front-door ids included in the scoped v1 route surface."""

        return tuple(row.front_door_id for row in self.public_front_door_route_rows)

    @property
    def public_front_door_route_ids(self) -> tuple[str, ...]:
        """Return public prepared front-door ids in stable order."""

        return tuple(row.front_door_id for row in self.public_front_door_route_rows)

    @property
    def public_route_reuse_matrix_schema_version(self) -> str:
        """Return the public route reuse matrix schema version."""

        return PUBLIC_ROUTE_REUSE_MATRIX_SCHEMA_VERSION

    @property
    def public_route_reuse_matrix_row_ids(self) -> tuple[str, ...]:
        """Return public route reuse matrix row ids in stable order."""

        return tuple(row.row_id for row in self.public_route_reuse_matrix_rows)

    @property
    def public_route_reuse_matrix_rows(self) -> tuple[PublicRouteReuseMatrixRow, ...]:
        """Describe shared execution without allocating a runtime per wrapper or format."""

        native = self.route("native_vortex_query")
        return tuple(
            PublicRouteReuseMatrixRow(
                row_id=family,
                operation_family=family,
                public_surfaces=_ALL_USER_FRONT_DOORS,
                source_variants=(
                    "csv", "tsv", "json", "jsonl", "parquet", "arrow-ipc", "avro", "orc",
                    "vortex", "declared_memory", "source_free",
                ),
                primary_route_id=native.route_id,
                shared_runtime_spine=PUBLIC_ROUTE_REUSE_MATRIX_SPINE,
                native_plan_route_family="native_vortex_unified_plan",
                native_plan_payload_kind="native_query_plan",
                materialization_decode_boundary=native.materialization_decode_boundary,
                typed_result_or_sink_contract="complete_typed_rows_or_committed_declared_output",
                evidence_fields=native.required_evidence,
                route_runtime_status=native.route_runtime_status,
                fallback_attempted=False,
                external_engine_invoked=False,
                claim_boundary=native.claim_boundary,
            )
            for family in PUBLIC_ROUTE_REUSE_MATRIX_REQUIRED_ROW_IDS
        )

    @property
    def v1_vortex_scope_document(self) -> str:
        """Return the canonical v1 Vortex runtime scope document path."""

        return V1_VORTEX_RUNTIME_SCOPE_DOCUMENT

    @property
    def v1_vortex_supported_starting_states(self) -> tuple[str, ...]:
        """Return v1-supported Vortex runtime starting states."""

        return V1_VORTEX_SUPPORTED_STARTING_STATES

    @property
    def v1_vortex_supported_primitive_route_ids(self) -> tuple[str, ...]:
        """Return scoped local Vortex primitive route ids admitted for v1."""

        return V1_VORTEX_SUPPORTED_PRIMITIVE_ROUTE_IDS

    @property
    def v1_vortex_supported_benchmark_scenario_ids(self) -> tuple[str, ...]:
        """Return prepared/native benchmark-family scenarios admitted for v1 Vortex scope."""

        return V1_VORTEX_SUPPORTED_BENCHMARK_SCENARIO_IDS

    @property
    def v1_vortex_unsupported_boundary_ids(self) -> tuple[str, ...]:
        """Return broad Vortex boundaries that remain outside v1 support."""

        return V1_VORTEX_UNSUPPORTED_BOUNDARY_IDS

    @property
    def v1_vortex_feature_profile_decision(self) -> str:
        """Return the package/build profile decision for v1 Vortex routes."""

        return V1_VORTEX_FEATURE_PROFILE_DECISION

    @property
    def v1_vortex_scope_ready(self) -> bool:
        """Whether discovery names the actual shared native runtime."""

        return (
            self.route_order == ("native_vortex_query", "object_store_lakehouse_runtime")
            and self.route("native_vortex_query").runtime_supported
            and self.all_no_fallback_no_external_engine
        )

    @property
    def vortex_normalization_contract(self) -> str:
        """Return the common input, computation and output contract."""

        return (
            "Compatibility inputs are normalized by native adapters; existing Vortex "
            "inputs and declared memory arrays enter native admission directly; source-free "
            "expressions bind native values. All wrappers then use the same native planner, "
            "operators, resource policy, and requested output. Preparation and retained "
            "source state never cache query answers."
        )

    def route(self, route_id: str) -> UserRouteCapabilityRow:
        """Return one route row by id."""

        normalized = route_id.strip()
        for row in self.rows:
            if row.route_id == normalized:
                return row
        raise KeyError(f"user route {route_id!r} is not in the capability report")

    def routes_for(
        self,
        *,
        input_family: str | None = None,
        desired_output: str | None = None,
    ) -> tuple[UserRouteCapabilityRow, ...]:
        """Return routes matching an input family and/or desired output token."""

        input_token = input_family.strip() if input_family is not None else None
        output_token = desired_output.strip() if desired_output is not None else None
        matches: list[UserRouteCapabilityRow] = []
        for row in self.rows:
            if input_token is not None and row.input_family != input_token:
                continue
            if output_token is not None and output_token not in row.desired_outputs:
                continue
            matches.append(row)
        return tuple(matches)


@dataclass(frozen=True, slots=True)
class LocalVortexPrimitiveRouteRow:
    """Operation-level route row for scoped local Vortex primitive front doors."""

    route_id: str
    primitive: str
    sql_surface: str
    python_surface: str
    dataframe_surface: str
    context_surface: str
    session_surface: str
    cli_command: str
    cli_args_template: str
    start_state: str
    vortex_normalization_point: str
    execution_mode: str
    output_route: str
    evidence_route: str
    materialization_decode_boundary: str
    supports_source_order_limit: bool
    route_runtime_status: str
    fallback_attempted: bool
    external_engine_invoked: bool
    required_evidence: tuple[str, ...]
    claim_gate_status: str
    claim_boundary: str

    @property
    def no_fallback_no_external_engine(self) -> bool:
        """Whether this primitive route preserves ShardLoom's no-fallback boundary."""

        return not self.fallback_attempted and not self.external_engine_invoked

    @property
    def runtime_supported(self) -> bool:
        """Whether this primitive route is admitted for global runtime use."""

        return self.route_runtime_status in {
            "global_runtime_supported",
            "production_admitted_local_workflow",
        }


@dataclass(frozen=True, slots=True)
class LocalVortexPrimitiveRouteReport:
    """Side-effect-free operation map for local Vortex primitive user routes."""

    rows: tuple[LocalVortexPrimitiveRouteRow, ...]

    @property
    def schema_version(self) -> str:
        """Return the report schema version."""

        return "shardloom.local_vortex_primitive_route_report.v1"

    @property
    def report_id(self) -> str:
        """Return the stable report id."""

        return "gar-runtime-impl-6d.local_vortex_primitive_routes"

    @property
    def route_order(self) -> tuple[str, ...]:
        """Return primitive route ids in stable order."""

        return tuple(row.route_id for row in self.rows)

    @property
    def all_runtime_supported(self) -> bool:
        """Whether every primitive route is globally runtime-supported."""

        return all(row.runtime_supported for row in self.rows)

    @property
    def all_no_fallback_no_external_engine(self) -> bool:
        """Whether every primitive route preserves no fallback and no external engine use."""

        return all(row.no_fallback_no_external_engine for row in self.rows)

    @property
    def command_coverage(self) -> tuple[str, ...]:
        """Return CLI commands covered by the primitive route map."""

        return tuple(dict.fromkeys(row.cli_command for row in self.rows))

    @property
    def source_order_limit_route_ids(self) -> tuple[str, ...]:
        """Return primitive routes that expose source-order LIMIT."""

        return tuple(
            row.route_id for row in self.rows if row.supports_source_order_limit
        )

    @property
    def v1_scope_document(self) -> str:
        """Return the canonical v1 Vortex runtime scope document path."""

        return V1_VORTEX_RUNTIME_SCOPE_DOCUMENT

    @property
    def v1_supported_route_ids(self) -> tuple[str, ...]:
        """Return v1-supported primitive route ids in stable order."""

        return V1_VORTEX_SUPPORTED_PRIMITIVE_ROUTE_IDS

    @property
    def v1_supported_starting_states(self) -> tuple[str, ...]:
        """Return v1-supported Vortex starting states."""

        return V1_VORTEX_SUPPORTED_STARTING_STATES

    @property
    def v1_unsupported_boundary_ids(self) -> tuple[str, ...]:
        """Return broad Vortex boundaries that remain unsupported for v1."""

        return V1_VORTEX_UNSUPPORTED_BOUNDARY_IDS

    @property
    def v1_feature_profile_decision(self) -> str:
        """Return the v1 Vortex package/build profile decision."""

        return V1_VORTEX_FEATURE_PROFILE_DECISION

    @property
    def v1_scope_ready(self) -> bool:
        """Whether primitive rows satisfy the v1 Vortex route scope."""

        row_ids = {row.route_id for row in self.rows}
        return (
            set(V1_VORTEX_SUPPORTED_PRIMITIVE_ROUTE_IDS).issubset(row_ids)
            and self.all_runtime_supported
            and self.all_no_fallback_no_external_engine
        )

    def route(self, route_id: str) -> LocalVortexPrimitiveRouteRow:
        """Return one primitive route row by id."""

        normalized = route_id.strip()
        for row in self.rows:
            if row.route_id == normalized:
                return row
        raise KeyError(f"local Vortex primitive route {route_id!r} is not in the report")


@dataclass(frozen=True, slots=True)
class SourcePreparedStateScopeReport:
    """Native source ownership and reuse requirements; discovery performs no I/O."""

    user_routes: UserRouteCapabilityReport

    @property
    def schema_version(self) -> str:
        return "shardloom.v1_source_prepared_state_scope.v1"

    @property
    def report_id(self) -> str:
        return "prod-v1-1c.source_prepared_state_scope"

    @property
    def scope_document(self) -> str:
        return V1_SOURCE_PREPARED_STATE_SCOPE_DOCUMENT

    @property
    def canonical_route(self) -> str:
        return V1_SOURCE_PREPARED_CANONICAL_ROUTE

    @property
    def supported_input_formats(self) -> tuple[str, ...]:
        return V1_SOURCE_PREPARED_SUPPORTED_INPUT_FORMATS

    @property
    def prepared_route_ids(self) -> tuple[str, ...]:
        return V1_SOURCE_PREPARED_ROUTE_IDS

    @property
    def invalidation_case_ids(self) -> tuple[str, ...]:
        return V1_SOURCE_PREPARED_INVALIDATION_CASE_IDS

    @property
    def golden_fixture_paths(self) -> tuple[str, ...]:
        return V1_SOURCE_PREPARED_GOLDEN_FIXTURE_PATHS

    @property
    def required_runtime_fields(self) -> tuple[str, ...]:
        return V1_SOURCE_PREPARED_REQUIRED_RUNTIME_FIELDS

    @property
    def unsupported_boundary_ids(self) -> tuple[str, ...]:
        return V1_SOURCE_PREPARED_UNSUPPORTED_BOUNDARY_IDS

    @property
    def state_owner(self) -> str:
        return "ResidentVortexSession"

    @property
    def reuse_scope(self) -> str:
        return "native_session_or_explicit_vortex_artifact"

    @property
    def reuse_policy(self) -> str:
        return "validate_source_generation_and_declaration_before_each_execution"

    @property
    def query_answers_cached(self) -> bool:
        return False

    @property
    def prepared_user_route_rows(self) -> tuple[UserRouteCapabilityRow, ...]:
        return tuple(self.user_routes.route(route_id) for route_id in self.prepared_route_ids)

    @property
    def all_no_fallback_no_external_engine(self) -> bool:
        return all(row.no_fallback_no_external_engine for row in self.prepared_user_route_rows)

    @property
    def v1_scope_ready(self) -> bool:
        return self.user_routes.v1_vortex_scope_ready and self.all_no_fallback_no_external_engine

    @property
    def claim_gate_status(self) -> str:
        return "not_claim_grade"

    @property
    def performance_claim_allowed(self) -> bool:
        return False

    @property
    def production_claim_allowed(self) -> bool:
        return False

    @property
    def spark_replacement_claim_allowed(self) -> bool:
        return False


@dataclass(frozen=True, slots=True)
class LocalOutputSinkScopeReport:
    """V1 local output and sink scope report."""

    dataframe_methods: tuple[DataFrameMethodCapability, ...]
    user_routes: UserRouteCapabilityReport

    @property
    def schema_version(self) -> str:
        """Return the report schema version."""

        return "shardloom.v1_local_output_sink_scope.v1"

    @property
    def report_id(self) -> str:
        """Return the stable report id."""

        return "prod-v1-1d.local_output_sink_scope"

    @property
    def scope_document(self) -> str:
        """Return the canonical v1 local output/sink scope document path."""

        return V1_LOCAL_OUTPUT_SINK_SCOPE_DOCUMENT

    @property
    def supported_output_formats(self) -> tuple[str, ...]:
        """Return all v1 local sink formats with scoped evidence."""

        return V1_LOCAL_OUTPUT_SINK_SUPPORTED_OUTPUT_FORMATS

    @property
    def default_output_formats(self) -> tuple[str, ...]:
        """Return local output formats available without structured-output feature gates."""

        return V1_LOCAL_OUTPUT_SINK_DEFAULT_OUTPUT_FORMATS

    @property
    def feature_gated_output_formats(self) -> tuple[str, ...]:
        """Return output formats admitted only behind feature gates."""

        return V1_LOCAL_OUTPUT_SINK_FEATURE_GATED_OUTPUT_FORMATS

    @property
    def user_write_methods(self) -> tuple[str, ...]:
        """Return user-facing write helpers included in this scope."""

        return V1_LOCAL_OUTPUT_SINK_USER_WRITE_METHODS

    @property
    def output_route_ids(self) -> tuple[str, ...]:
        """Return route ids with local output or sink evidence in scope."""

        return V1_LOCAL_OUTPUT_SINK_ROUTE_IDS

    @property
    def write_policy_ids(self) -> tuple[str, ...]:
        """Return local write policies made explicit by this v1 scope."""

        return V1_LOCAL_OUTPUT_SINK_WRITE_POLICY_IDS

    @property
    def golden_fixture_paths(self) -> tuple[str, ...]:
        """Return machine-readable fixture paths owned by this scope."""

        return V1_LOCAL_OUTPUT_SINK_GOLDEN_FIXTURE_PATHS

    @property
    def required_runtime_fields(self) -> tuple[str, ...]:
        """Declare fields emitted by successful shared native writes."""

        return V1_LOCAL_OUTPUT_SINK_REQUIRED_RUNTIME_FIELDS

    @property
    def unsupported_boundary_ids(self) -> tuple[str, ...]:
        """Return local output boundaries outside v1 support."""

        return V1_LOCAL_OUTPUT_SINK_UNSUPPORTED_BOUNDARY_IDS

    @property
    def write_method_rows(self) -> tuple[DataFrameMethodCapability, ...]:
        """Return DataFrame/query-builder method rows for admitted local writes."""

        methods = set(self.user_write_methods)
        return tuple(row for row in self.dataframe_methods if row.method in methods)

    @property
    def output_user_route_rows(self) -> tuple[UserRouteCapabilityRow, ...]:
        """Return route rows covered by the local output/sink scope."""

        return tuple(self.user_routes.route(route_id) for route_id in self.output_route_ids)

    @property
    def all_write_methods_registered(self) -> bool:
        """Whether every scoped write helper has a method capability row."""

        return {row.method for row in self.write_method_rows} == set(self.user_write_methods)

    @property
    def all_write_methods_no_fallback_no_external_engine(self) -> bool:
        """Whether every scoped write method preserves the no-fallback boundary."""

        return all(
            row.fallback_attempted is False
            and row.external_engine_invoked is False
            and row.claim_gate_status == "not_claim_grade"
            and (
                (row.runtime_execution and row.write_io)
                or (row.support_status == "runtime_expansion_pending" and row.blocker_id)
            )
            for row in self.write_method_rows
        )

    @property
    def all_output_routes_no_fallback_no_external_engine(self) -> bool:
        """Whether every covered route preserves no fallback and no external execution."""

        return all(row.no_fallback_no_external_engine for row in self.output_user_route_rows)

    @property
    def all_output_routes_emit_sink_evidence(self) -> bool:
        """Whether covered routes mention sink evidence or deterministic sink blockers."""

        tokens = ("output", "sink", "result", "quarantine")
        evidence_tokens = (
            "output",
            "sink",
            "certificate",
            "native i/o",
            "route fields",
            "stage timing",
            "route-runtime",
            "replay",
        )
        return all(
            (
                any(token in row.output_route.lower() for token in tokens)
                and any(token in row.evidence_route.lower() for token in evidence_tokens)
            )
            or (
                row.route_runtime_status == "runtime_expansion_pending"
                and "unsupported diagnostic" in row.evidence_route.lower()
                and row.no_fallback_no_external_engine
            )
            for row in self.output_user_route_rows
        )

    @property
    def all_feature_gated_formats_labeled(self) -> bool:
        """Whether feature-gated formats are labeled in method or route claim text."""

        required = set(self.feature_gated_output_formats)
        text = " ".join(
            [
                *(row.claim_boundary.lower() for row in self.write_method_rows),
                *(row.output_route.lower() for row in self.output_user_route_rows),
                *(row.claim_boundary.lower() for row in self.output_user_route_rows),
            ]
        )
        aliases = {
            "arrow-ipc": ("arrow-ipc", "arrow ipc", "arrow_ipc"),
        }
        return all(
            any(alias in text for alias in aliases.get(format_id, (format_id,)))
            for format_id in required
        )

    @property
    def write_policy_contract_ready(self) -> bool:
        """Whether v1 write-policy posture is explicit and complete."""

        return set(self.write_policy_ids) == {
            "error_if_exists_by_default",
            "explicit_allow_overwrite",
            "append_mode_unsupported",
            "atomic_rename_same_directory",
            "partial_write_cleanup_reported",
        }

    @property
    def v1_scope_ready(self) -> bool:
        """Whether current rows satisfy the v1 local output/sink scope."""

        return (
            self.all_write_methods_registered
            and self.all_write_methods_no_fallback_no_external_engine
            and self.all_output_routes_no_fallback_no_external_engine
            and self.all_output_routes_emit_sink_evidence
            and self.all_feature_gated_formats_labeled
            and self.write_policy_contract_ready
        )

    @property
    def claim_gate_status(self) -> str:
        """Return the claim gate status for this scope."""

        return "not_claim_grade"

    @property
    def performance_claim_allowed(self) -> bool:
        """Whether this scope report authorizes a performance claim."""

        return False

    @property
    def production_claim_allowed(self) -> bool:
        """Whether this scope report authorizes production readiness."""

        return False

    @property
    def spark_replacement_claim_allowed(self) -> bool:
        """Whether this scope report authorizes Spark replacement claims."""

        return False


_ALL_USER_FRONT_DOORS = ("SQL", "Python", "DataFrame", "context", "session", "CLI")


@dataclass(frozen=True, slots=True)
class ETLWorkflowCapabilityRow:
    """Support, evidence, and claim boundary for one user-facing ETL workflow family."""

    workflow_id: str
    title: str
    status: str
    execution_mode: str
    engine_mode: str
    inputs: tuple[str, ...]
    outputs: tuple[str, ...]
    evidence_fields: tuple[str, ...]
    blocker_id: str | None
    claim_gate_status: str
    runtime_execution: bool
    data_read: bool
    write_io: bool
    object_store_io: bool
    table_runtime: bool
    production_claim_allowed: bool
    fallback_attempted: bool
    external_engine_invoked: bool
    claim_boundary: str

    @property
    def ready_or_smoke_supported(self) -> bool:
        """Whether the row has a scoped local ready/smoke path."""

        return self.status in {"ready_local", "smoke_supported"}

    @property
    def report_only(self) -> bool:
        """Whether the row is inspectable posture without runtime support."""

        return self.status == "report_only"

    @property
    def blocked(self) -> bool:
        """Whether the row is deliberately blocked until future evidence exists."""

        return self.status == "blocked"

    @property
    def no_fallback_no_external_engine(self) -> bool:
        """Whether the row preserves the no-fallback/no-external-engine boundary."""

        return not self.fallback_attempted and not self.external_engine_invoked


@dataclass(frozen=True, slots=True)
class ETLWorkflowCapabilityMatrix:
    """Report-only ETL workflow matrix for user-facing local paths and blockers."""

    capability: "CapabilityView"
    rows: tuple[ETLWorkflowCapabilityRow, ...]

    @classmethod
    def from_capability(cls, capability: "CapabilityView") -> "ETLWorkflowCapabilityMatrix":
        """Build the static ETL workflow matrix from the workflow capability view."""

        from ._workflow_catalog import ETL_WORKFLOW_CAPABILITY_ROWS

        rows = (
            ETL_WORKFLOW_CAPABILITY_ROWS
            if capability.field("etl_workflow_matrix_schema_version")
            else ()
        )
        return cls(capability=capability, rows=rows)

    @property
    def schema_version(self) -> str | None:
        """Return the CLI-advertised ETL workflow matrix schema version."""

        return self.capability.field("etl_workflow_matrix_schema_version")

    @property
    def matrix_id(self) -> str | None:
        """Return the CLI-advertised ETL workflow matrix identifier."""

        return self.capability.field("etl_workflow_matrix_id")

    @property
    def row_order(self) -> tuple[str, ...]:
        """Return stable ETL workflow row IDs."""

        return tuple(row.workflow_id for row in self.rows)

    @property
    def supported_local_rows(self) -> tuple[str, ...]:
        """Return rows with scoped local ready/smoke evidence."""

        return tuple(row.workflow_id for row in self.rows if row.ready_or_smoke_supported)

    @property
    def report_only_rows(self) -> tuple[str, ...]:
        """Return rows that expose report-only posture."""

        return tuple(row.workflow_id for row in self.rows if row.report_only)

    @property
    def blocked_rows(self) -> tuple[str, ...]:
        """Return rows that remain blocked."""

        return tuple(row.workflow_id for row in self.rows if row.blocked)

    @property
    def claim_gate_statuses(self) -> tuple[str, ...]:
        """Return claim-gate statuses in stable first-seen order."""

        return tuple(dict.fromkeys(row.claim_gate_status for row in self.rows))

    @property
    def all_no_fallback_no_external_engine(self) -> bool:
        """Whether every row preserves no fallback and no external engine invocation."""

        return all(row.no_fallback_no_external_engine for row in self.rows)

    @property
    def production_etl_claim_allowed(self) -> bool:
        """Whether any row allows a production ETL claim."""

        return any(row.production_claim_allowed for row in self.rows)

    @property
    def object_store_or_table_runtime_supported(self) -> bool:
        """Whether object-store/table runtime is supported by any ETL row."""

        return any(row.object_store_io or row.table_runtime for row in self.rows)

    def row(self, workflow_id: str) -> ETLWorkflowCapabilityRow:
        """Return one ETL workflow row by ID."""

        normalized = workflow_id.strip().lower().replace("-", "_")
        for row in self.rows:
            if row.workflow_id == normalized:
                return row
        raise KeyError(f"ETL workflow {workflow_id!r} is not in the capability matrix")
