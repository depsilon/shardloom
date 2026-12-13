"""Side-effect-free user context helpers for the ShardLoom Python client."""

from __future__ import annotations

import os
import json
from datetime import date
from hashlib import sha256
from pathlib import Path
from time import time_ns
from typing import TYPE_CHECKING as _TYPE_CHECKING
from typing import Mapping, Sequence

from ._compat import dataclass
from . import client as _client
from ._exports import deferred_exports as _deferred_exports
from .client import (
    Binary,
    DEFAULT_PROFILE_ORDER,
    PublicWorkflowExecution,
    PublicWorkflowRoute,
    ShardLoomClient,
)
from .models import Diagnostic, OutputEnvelope
from .execution_resources import (
    ExecutionResourceLimits, ExecutionResources, optional_resources, resolve_resources,
    merge_resource_limits,
)
from .query import (
    LazyFrame,
    UnsupportedWorkflowOperationReport,
    Result,
    WorkflowSource,
    calendar as generated_calendar,
    dataframe_generated_with_column as generated_dataframe_generated_with_column,
    dataframe_source_free_projection as generated_dataframe_source_free_projection,
    from_arrow_ipc,
    from_arrow_table,
    from_result,
    from_vortex_ipc,
    from_pandas,
    from_rows,
    from_batches,
    literal_table as generated_literal_table,
    range as generated_range,
    read as read_source,
    read_arrow_ipc,
    read_avro,
    sql_literal_select as generated_sql_literal_select,
    sql_values as generated_sql_values,
    read_csv,
    read_tsv,
    read_json,
    read_orc,
    read_parquet,
    read_vortex,
    sequence as generated_sequence,
    sql as sql_workflow,
)
from .session import ShardLoomSession

DEFAULT_CAPABILITY_SCOPES = (
    "python",
    "deployment",
    "data-etl",
    "dataframe",
    "compatibility",
    "adapters",
    "functions",
    "operators",
    "sql",
    "certification",
    "engines",
    "workflow",
    "remote-api",
    "api-surfaces",
    "cross-cg",
)
SUPPORTED_ENGINE_MODES = ("auto", "batch", "live", "hybrid")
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
_OBJECT_STORE_GENERATED_OUTPUT_DEFAULT_ROWS: tuple[Mapping[str, object], ...] = (
    {"value": 1},
)


@dataclass(frozen=True, slots=True)
class CapabilityPosture:
    """Normalized support, claim, and effect posture for one capability view."""

    scope: str
    command_status: str
    support_status: str | None
    claim_gate_status: str | None
    claim_gate_statuses: tuple[str, ...]
    severity: str | None
    supported: bool
    report_only: bool
    unsupported: bool
    claim_grade: bool
    no_runtime: bool
    runtime_execution: bool
    data_read: bool
    write_io: bool
    object_store_io: bool
    catalog_io: bool
    no_effects: bool
    fallback_attempted: bool
    fallback_allowed: bool
    no_fallback: bool
    external_engine_invoked: bool
    blocker_ids: tuple[str, ...]
    required_evidence: tuple[str, ...]
    required_gates: tuple[str, ...]
    materialization_boundaries: tuple[str, ...]
    suggested_next_action: str | None


@dataclass(frozen=True, slots=True)
class DataFrameMethodCapability:
    """Support, evidence, and claim boundary for one Python DataFrame-style method."""

    method: str
    family: str
    support_status: str
    claim_gate_status: str
    diagnostic_operation: str | None
    blocker_id: str | None
    future_contract_blocker_ids: tuple[str, ...]
    required_evidence: tuple[str, ...]
    runtime_execution: bool
    data_read: bool
    write_io: bool
    materialization_required: bool
    fallback_attempted: bool
    external_engine_invoked: bool
    claim_boundary: str

    @property
    def supported_plan_only(self) -> bool:
        """Whether the method is supported only as a lazy/report declaration."""

        return self.support_status in {
            "lazy_plan_supported",
            "lazy_group_handle_supported",
            "source_declaration_supported",
        }

    @property
    def unsupported(self) -> bool:
        """Whether the method is currently an unsupported diagnostic surface."""

        return "unsupported" in self.support_status

    @property
    def no_fallback_no_external_engine(self) -> bool:
        """Whether the row preserves the no-fallback/no-external-engine boundary."""

        return not self.fallback_attempted and not self.external_engine_invoked


@dataclass(frozen=True, slots=True)
class DataFrameMethodCapabilityMatrix:
    """Report-only Python DataFrame/query-builder method capability matrix."""

    capability: "CapabilityView"
    rows: tuple[DataFrameMethodCapability, ...]

    @classmethod
    def from_capability(
        cls,
        capability: "CapabilityView",
    ) -> "DataFrameMethodCapabilityMatrix":
        """Build the static method matrix from a DataFrame capability view."""

        from ._dataframe_catalog import DATAFRAME_METHOD_CAPABILITY_ROWS

        return cls(capability=capability, rows=DATAFRAME_METHOD_CAPABILITY_ROWS)

    @property
    def scope(self) -> str:
        """Return the underlying capability scope."""

        return self.capability.scope

    @property
    def row_order(self) -> tuple[str, ...]:
        """Return method names in stable matrix order."""

        return tuple(row.method for row in self.rows)

    @property
    def family_order(self) -> tuple[str, ...]:
        """Return families in first-seen stable order."""

        return tuple(dict.fromkeys(row.family for row in self.rows))

    @property
    def plan_only_methods(self) -> tuple[str, ...]:
        """Return methods that are supported only as no-read lazy declarations."""

        return tuple(row.method for row in self.rows if row.supported_plan_only)

    @property
    def unsupported_methods(self) -> tuple[str, ...]:
        """Return methods that expose deterministic unsupported diagnostics."""

        return tuple(row.method for row in self.rows if row.unsupported)

    @property
    def future_contract_blocker_ids(self) -> tuple[str, ...]:
        """Return stable blocker IDs for scoped variants that need future contracts."""

        return tuple(
            dict.fromkeys(
                blocker_id
                for row in self.rows
                for blocker_id in row.future_contract_blocker_ids
            )
        )

    @property
    def claim_gate_statuses(self) -> tuple[str, ...]:
        """Return claim-gate statuses across DataFrame method rows."""

        return tuple(dict.fromkeys(row.claim_gate_status for row in self.rows))

    @property
    def all_no_fallback_no_external_engine(self) -> bool:
        """Whether every method row preserves no fallback and no external engine."""

        return all(row.no_fallback_no_external_engine for row in self.rows)

    @property
    def any_runtime_execution(self) -> bool:
        """Whether any method row reports runtime execution."""

        return any(row.runtime_execution for row in self.rows)

    @property
    def any_data_read(self) -> bool:
        """Whether any method row reports data reads."""

        return any(row.data_read for row in self.rows)

    @property
    def any_write_io(self) -> bool:
        """Whether any method row reports write I/O."""

        return any(row.write_io for row in self.rows)

    def family(self, name: str) -> tuple[DataFrameMethodCapability, ...]:
        """Return rows for a method family."""

        normalized = name.strip().lower().replace("-", "_")
        return tuple(row for row in self.rows if row.family == normalized)

    def row(self, method: str) -> DataFrameMethodCapability:
        """Return one matrix row by Python method name."""

        normalized = method.strip()
        for row in self.rows:
            if row.method == normalized:
                return row
        raise KeyError(f"DataFrame method {method!r} is not in the capability matrix")


@dataclass(frozen=True, slots=True)
class DataFrameFutureContractClassification:
    """Classify a broad DataFrame/Python variant outside a scoped admitted method."""

    blocker_id: str
    affected_methods: tuple[str, ...]
    classification: str
    current_runtime_status: str
    v1_resolution: str
    next_action: str
    fallback_attempted: bool
    external_engine_invoked: bool


@dataclass(frozen=True, slots=True)
class DataFrameFutureContractClassificationMatrix:
    """Machine-readable classifier for future-contract variants on admitted methods."""

    rows: tuple[DataFrameFutureContractClassification, ...]

    @property
    def blocker_ids(self) -> tuple[str, ...]:
        """Return classified blocker ids in stable order."""

        return tuple(row.blocker_id for row in self.rows)

    @property
    def classification_counts(self) -> dict[str, int]:
        """Return counts by future-contract classification."""

        counts: dict[str, int] = {}
        for row in self.rows:
            counts[row.classification] = counts.get(row.classification, 0) + 1
        return counts

    @property
    def repo_feasible_rows(self) -> tuple[DataFrameFutureContractClassification, ...]:
        """Return rows that represent feasible future runtime broadening work."""

        return tuple(
            row
            for row in self.rows
            if row.classification == "repo_feasible_contract_needed"
        )

    @property
    def unsafe_callable_rows(self) -> tuple[DataFrameFutureContractClassification, ...]:
        """Return rows blocked on typed/sandboxed Python callable contracts."""

        return tuple(
            row for row in self.rows if row.classification == "unsafe_callable_boundary"
        )

    @property
    def all_no_fallback_no_external_engine(self) -> bool:
        """Whether every future-contract boundary preserves the no-fallback invariant."""

        return all(
            not row.fallback_attempted and not row.external_engine_invoked
            for row in self.rows
        )

    def row(self, blocker_id: str) -> DataFrameFutureContractClassification:
        """Return one future-contract classifier row by blocker id."""

        for row in self.rows:
            if row.blocker_id == blocker_id:
                return row
        raise KeyError(f"Future contract blocker {blocker_id!r} is not classified")


@dataclass(frozen=True, slots=True)
class GeneratedObjectStoreOutputReport:
    """Typed view over generated rows staged into a local-emulator object-store write."""

    target_uri: str
    staging_path: str
    output_format: str
    provider_profile: str
    generated_report: Result
    object_store_report: OutputEnvelope
    object_store_recovery_report: OutputEnvelope | None = None

    @property
    def envelope(self) -> OutputEnvelope:
        """Return the final object-store write envelope."""

        return self.object_store_report

    @property
    def command(self) -> str:
        """Return the final object-store write command name."""

        return self.object_store_report.command

    @property
    def status(self) -> str:
        """Return the final object-store write status."""

        return self.object_store_report.status

    @property
    def generated_source_created(self) -> bool:
        """Whether the shared native writer committed the generated rows."""

        return self.generated_report.output_commit_status == "committed"

    @property
    def object_store_write_status(self) -> str | None:
        """Return the object-store write status field."""

        return self.object_store_report.field("object_store_write_status")

    @property
    def commit_protocol_status(self) -> str | None:
        """Return the object-store commit protocol status."""

        return self.object_store_report.field("commit_protocol_status")

    @property
    def rollback_status(self) -> str | None:
        """Return local-emulator rollback status when requested."""

        return self.object_store_report.field("rollback_status")

    @property
    def object_store_write_recovery_status(self) -> str | None:
        """Return the local-emulator write recovery status when replay was requested."""

        if self.object_store_recovery_report is None:
            return None
        return self.object_store_recovery_report.field("object_store_write_recovery_status")

    @property
    def recovery_replay_status(self) -> str | None:
        """Return the sidecar recovery replay status when present."""

        if self.object_store_recovery_report is None:
            return None
        return self.object_store_recovery_report.field("recovery_replay_status")

    @property
    def output_replay_verified(self) -> bool:
        """Whether committed local-emulator object output replay was verified."""

        return self.object_store_write_recovery_status == "recovered"

    @property
    def object_store_io(self) -> bool:
        """Whether the final route performed object-store IO."""

        return (
            self.object_store_report.field_bool("object_store_io", False) is True
            or (
                self.object_store_recovery_report is not None
                and self.object_store_recovery_report.field_bool(
                    "object_store_io",
                    False,
                )
                is True
            )
        )

    @property
    def object_store_read_io(self) -> bool:
        """Whether the route performed recovery read I/O."""

        return (
            self.object_store_recovery_report is not None
            and self.object_store_recovery_report.field_bool("object_store_read_io", False) is True
        )

    @property
    def object_store_write_io(self) -> bool:
        """Whether the final route performed object-store write IO."""

        return self.object_store_report.field_bool("object_store_write_io", False) is True

    @property
    def write_io(self) -> bool:
        """Whether the route performed write IO."""

        return self.object_store_write_io

    @property
    def runtime_execution(self) -> bool:
        """Whether the scoped generated-output object-store route executed."""

        recovery_ok = (
            self.object_store_recovery_report is None
            or self.object_store_recovery_report.status == "success"
        )
        return self.generated_source_created and self.object_store_write_io and recovery_ok

    @property
    def fallback_attempted(self) -> bool:
        """Whether any route stage attempted fallback execution."""

        return (
            self.generated_report.fallback_attempted
            or self.object_store_report.fallback.attempted
            or self.object_store_report.field_bool("fallback_attempted", False) is True
            or (
                self.object_store_recovery_report is not None
                and (
                    self.object_store_recovery_report.fallback.attempted
                    or self.object_store_recovery_report.field_bool(
                        "fallback_attempted",
                        False,
                    )
                    is True
                )
            )
        )

    @property
    def external_engine_invoked(self) -> bool:
        """Whether any route stage invoked an external engine."""

        return (
            self.generated_report.external_engine_invoked
            or self.object_store_report.field_bool("external_engine_invoked", False) is True
            or (
                self.object_store_recovery_report is not None
                and self.object_store_recovery_report.field_bool(
                    "external_engine_invoked",
                    False,
                )
                is True
            )
        )

    @property
    def claim_gate_status(self) -> str | None:
        """Return the final object-store route claim-gate status."""

        return self.object_store_report.field("claim_gate_status")


@dataclass(frozen=True, slots=True)
class GeneratedPartitionedObjectStoreOutputReport:
    """Typed view over generated rows written to a partitioned local-emulator object-store path."""

    partition_root_uri: str
    partition_values: Mapping[str, str]
    partitioned_target_uri: str
    generated_object_store_report: GeneratedObjectStoreOutputReport
    partition_discovery_report: OutputEnvelope

    @property
    def envelope(self) -> OutputEnvelope:
        """Return the partition discovery envelope for the final proof step."""

        return self.partition_discovery_report

    @property
    def command(self) -> str:
        """Return the final proof command name."""

        return self.partition_discovery_report.command

    @property
    def status(self) -> str:
        """Return the final proof status."""

        return self.partition_discovery_report.status

    @property
    def generated_source_created(self) -> bool:
        """Whether generated-source staging evidence was emitted."""

        return self.generated_object_store_report.generated_source_created

    @property
    def object_store_write_status(self) -> str | None:
        """Return the object-store write status."""

        return self.generated_object_store_report.object_store_write_status

    @property
    def object_store_write_recovery_status(self) -> str | None:
        """Return the object-store write recovery status."""

        return self.generated_object_store_report.object_store_write_recovery_status

    @property
    def output_replay_verified(self) -> bool:
        """Whether committed object-store output replay was verified."""

        return self.generated_object_store_report.output_replay_verified

    @property
    def partition_discovery_status(self) -> str | None:
        """Return the partition discovery status."""

        return self.partition_discovery_report.field("partition_discovery_status")

    @property
    def discovered_partition_columns(self) -> tuple[str, ...]:
        """Return discovered partition columns from the local-emulator listing."""

        return _split_csv(self.partition_discovery_report.field("discovered_partition_columns"))

    @property
    def object_store_io(self) -> bool:
        """Whether any scoped local-emulator object-store I/O occurred."""

        return (
            self.generated_object_store_report.object_store_io
            or self.partition_discovery_report.field_bool("object_store_io", False) is True
        )

    @property
    def object_store_listing_io(self) -> bool:
        """Whether the partition discovery step listed local-emulator directories."""

        return self.partition_discovery_report.field_bool("object_store_listing_io", False) is True

    @property
    def write_io(self) -> bool:
        """Whether the generated output route wrote local-emulator output."""

        return self.generated_object_store_report.write_io

    @property
    def runtime_execution(self) -> bool:
        """Whether the generated-output write and partition proof both executed."""

        return (
            self.generated_object_store_report.runtime_execution
            and self.partition_discovery_status == "succeeded"
        )

    @property
    def fallback_attempted(self) -> bool:
        """Whether any route stage attempted fallback execution."""

        return (
            self.generated_object_store_report.fallback_attempted
            or self.partition_discovery_report.fallback.attempted
            or self.partition_discovery_report.field_bool("fallback_attempted", False) is True
        )

    @property
    def external_engine_invoked(self) -> bool:
        """Whether any route stage invoked an external engine."""

        return (
            self.generated_object_store_report.external_engine_invoked
            or self.partition_discovery_report.field_bool("external_engine_invoked", False) is True
        )

    @property
    def claim_gate_status(self) -> str | None:
        """Return the final partition discovery claim-gate status."""

        return self.partition_discovery_report.field("claim_gate_status")


@dataclass(frozen=True, slots=True)
class FoundryGeneratedOutputReport:
    """Typed view over the local Foundry-style generated-output dataset route."""

    output_ref: str
    result_dataset_path: str
    evidence_dataset_path: str
    generated_report: Result
    result_dataset_report: Mapping[str, object]
    evidence_dataset_report: Mapping[str, object]

    @property
    def envelope(self) -> OutputEnvelope:
        """Return the ShardLoom generated-source write envelope."""

        return self.generated_report.envelope

    @property
    def command(self) -> str:
        """Return the ShardLoom command used for generated rows."""

        return self.generated_report.envelope.command

    @property
    def status(self) -> str:
        """Return the generated-output status."""

        return self.generated_report.envelope.status

    @property
    def runtime_execution(self) -> bool:
        """Whether the local Foundry-style generated-output route executed."""

        return self.generated_report.envelope.status == "success"

    @property
    def generated_source_created(self) -> bool:
        """Whether the shared native writer committed the generated rows."""

        return self.generated_report.output_commit_status == "committed"

    @property
    def foundry_style_output_api_invoked(self) -> bool:
        """Whether the local Foundry-style output API boundary wrote datasets."""

        return (
            self.result_dataset_report.get("foundry_style_output_api_invoked") is True
            and self.evidence_dataset_report.get("foundry_style_output_api_invoked") is True
        )

    @property
    def foundry_runtime_invoked(self) -> bool:
        """Whether real Foundry runtime was invoked."""

        return False

    @property
    def foundry_output_api_invoked(self) -> bool:
        """Whether real Foundry output APIs were invoked."""

        return False

    @property
    def write_io(self) -> bool:
        """Whether the local Foundry-style route wrote output artifacts."""

        return self.foundry_style_output_api_invoked

    @property
    def fallback_attempted(self) -> bool:
        """Whether the route attempted fallback execution."""

        return self.generated_report.fallback_attempted

    @property
    def external_engine_invoked(self) -> bool:
        """Whether the route invoked an external engine."""

        return self.generated_report.external_engine_invoked

    @property
    def claim_gate_status(self) -> str:
        """Return the generated-output claim-gate status."""

        if self.runtime_execution and self.foundry_style_output_api_invoked:
            return "not_claim_grade"
        return "not_claim_grade"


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


@dataclass(frozen=True, slots=True)
class GeneratedSourceCaseCapability:
    """Support and claim posture for one generated-source contract case."""

    case: str
    support_status: str | None
    generated_source_certificate_status: str | None
    generated_source_created: bool | None
    output_io_performed: bool | None
    blocker_id: str | None
    claim_gate_status: str | None


@dataclass(frozen=True, slots=True)
class GeneratedSourceCertificateContract:
    """Typed view over report-only GeneratedSourceCertificate contract fields."""

    capability: "CapabilityView"

    @property
    def schema_version(self) -> str | None:
        """Return the generated-source contract schema version."""

        return self.capability.field("generated_source_contract_schema_version")

    @property
    def report_id(self) -> str | None:
        """Return the generated-source contract report identifier."""

        return self.capability.field("generated_source_contract_report_id")

    @property
    def certificate_schema_version(self) -> str | None:
        """Return the future GeneratedSourceCertificate schema version."""

        return self.capability.field("generated_source_certificate_schema_version")

    @property
    def support_status_vocabulary(self) -> tuple[str, ...]:
        """Return supported generated-source posture status tokens."""

        return _split_csv(
            self.capability.field("generated_source_support_status_vocabulary")
        )

    @property
    def case_order(self) -> tuple[str, ...]:
        """Return generated-source cases in stable report order."""

        return _split_csv(self.capability.field("generated_source_case_order"))

    @property
    def required_field_order(self) -> tuple[str, ...]:
        """Return fields required before generated-output runtime can be claimed."""

        return _split_csv(self.capability.field("generated_source_required_field_order"))

    @property
    def claim_gate_status(self) -> str | None:
        """Return the contract-level claim gate status."""

        return self.capability.field("generated_source_contract_claim_gate_status")

    @property
    def present(self) -> bool:
        """Whether this capability view exposes the generated-source contract."""

        return self.schema_version is not None

    @property
    def all_no_fallback_no_external_engine(self) -> bool:
        """Whether the contract reports no fallback and no external engine invocation."""

        return (
            self.capability.envelope.field_bool(
                "generated_source_contract_fallback_attempted", True
            )
            is False
            and self.capability.envelope.field_bool(
                "generated_source_contract_external_engine_invoked", True
            )
            is False
            and not self.capability.fallback_attempted
            and not self.capability.external_engine_invoked
        )

    @property
    def no_object_store_or_foundry_runtime(self) -> bool:
        """Whether object-store and Foundry generated-output runtime remain uninvoked."""

        return (
            self.capability.envelope.field_bool(
                "generated_source_contract_object_store_io_performed", True
            )
            is False
            and self.capability.envelope.field_bool(
                "generated_source_contract_foundry_runtime_invoked", True
            )
            is False
        )

    @property
    def broad_sql_dataframe_claim_allowed(self) -> bool:
        """Whether broad SQL/DataFrame generated-output claims are allowed."""

        return (
            self.capability.envelope.field_bool(
                "generated_source_contract_broad_sql_dataframe_claim_allowed", False
            )
            is True
        )

    @property
    def no_dataset_smoke_separate_from_generated_output(self) -> bool:
        """Whether no-dataset smoke remains distinct from generated-output execution."""

        smoke = self.row("no_dataset_smoke")
        return (
            smoke.support_status == "smoke_only"
            and smoke.generated_source_certificate_status
            == "not_applicable_no_generated_rows"
            and smoke.generated_source_created is False
            and smoke.output_io_performed is False
            and self.capability.envelope.field_bool("source_io_performed", True)
            is False
        )

    def row(self, case: str) -> GeneratedSourceCaseCapability:
        """Return the generated-source contract row for a case."""

        normalized = case.strip().lower().replace("-", "_")
        if normalized not in {
            "no_dataset_smoke",
            "user_generated_source",
            "engine_native_generated_source",
        }:
            raise KeyError(f"generated-source case {case!r} is not in the contract")
        return GeneratedSourceCaseCapability(
            case=normalized,
            support_status=self.capability.field(f"{normalized}_support_status"),
            generated_source_certificate_status=self.capability.field(
                f"{normalized}_generated_source_certificate_status"
            ),
            generated_source_created=self.capability.envelope.field_bool(
                f"{normalized}_generated_source_created"
            ),
            output_io_performed=self.capability.envelope.field_bool(
                f"{normalized}_output_io_performed"
            ),
            blocker_id=self.capability.field(f"{normalized}_blocker_id"),
            claim_gate_status=self.capability.field(f"{normalized}_claim_gate_status"),
        )

    @property
    def no_dataset_smoke(self) -> GeneratedSourceCaseCapability:
        """Return the no-dataset smoke contract row."""

        return self.row("no_dataset_smoke")

    @property
    def user_generated_source(self) -> GeneratedSourceCaseCapability:
        """Return the report-only user-generated source contract row."""

        return self.row("user_generated_source")

    @property
    def engine_native_generated_source(self) -> GeneratedSourceCaseCapability:
        """Return the report-only engine-native generated-source contract row."""

        return self.row("engine_native_generated_source")


@dataclass(frozen=True, slots=True)
class GeneratedSourceApiAdmissionRow:
    """Support and evidence posture for one source-free generated-output API form."""

    row_id: str
    support_status: str | None
    runtime_execution: bool | None
    data_read: bool | None
    write_io: bool | None
    source_io_performed: bool | None
    generated_source_created: bool | None
    blocker_id: str | None
    required_evidence: tuple[str, ...]
    claim_gate_status: str | None
    fallback_attempted: bool | None
    external_engine_invoked: bool | None
    fallback_execution_allowed: bool | None

    @property
    def no_fallback_no_external_engine(self) -> bool:
        """Whether the row preserves no-fallback and no-external-engine posture."""

        return (
            self.fallback_attempted is False
            and self.external_engine_invoked is False
            and self.fallback_execution_allowed is False
        )

    @property
    def fixture_smoke_supported(self) -> bool:
        """Whether the row is a legacy scoped fixture-smoke surface."""

        return self.support_status == "fixture_smoke_supported"

    @property
    def runtime_supported(self) -> bool:
        """Whether the row is admitted as generated-output runtime."""

        return self.support_status == "runtime-supported"

    @property
    def report_only(self) -> bool:
        """Whether the row is capability vocabulary without runtime execution."""

        return self.support_status == "report_only"


@dataclass(frozen=True, slots=True)
class GeneratedSourceApiAdmissionMatrix:
    """Typed view over source-free SQL/DataFrame/Python/API admission rows."""

    capability: "CapabilityView"

    @property
    def schema_version(self) -> str | None:
        """Return the source-free API admission matrix schema version."""

        return self.capability.field("generated_source_api_admission_schema_version")

    @property
    def matrix_id(self) -> str | None:
        """Return the source-free API admission matrix identifier."""

        return self.capability.field("generated_source_api_admission_matrix_id")

    @property
    def present(self) -> bool:
        """Whether this capability exposes the source-free API admission matrix."""

        return self.schema_version is not None

    @property
    def support_status_vocabulary(self) -> tuple[str, ...]:
        """Return supported posture tokens for admission rows."""

        return _split_csv(
            self.capability.field("generated_source_api_admission_support_status_vocabulary")
        )

    @property
    def row_order(self) -> tuple[str, ...]:
        """Return source-free admission row IDs in stable order."""

        return _split_csv(self.capability.field("generated_source_api_admission_row_order"))

    @property
    def python_row_order(self) -> tuple[str, ...]:
        """Return Python admission rows."""

        return _split_csv(
            self.capability.field("generated_source_api_admission_python_row_order")
        )

    @property
    def sql_row_order(self) -> tuple[str, ...]:
        """Return SQL admission rows."""

        return _split_csv(
            self.capability.field("generated_source_api_admission_sql_row_order")
        )

    @property
    def dataframe_row_order(self) -> tuple[str, ...]:
        """Return DataFrame admission rows."""

        return _split_csv(
            self.capability.field("generated_source_api_admission_dataframe_row_order")
        )

    @property
    def claim_gate_status(self) -> str | None:
        """Return the admission-matrix claim gate status."""

        return self.capability.field("generated_source_api_admission_claim_gate_status")

    @property
    def all_no_fallback_no_external_engine(self) -> bool:
        """Whether every exposed row preserves no fallback and no external engine."""

        keys = (
            "generated_source_api_admission_fallback_attempted",
            "generated_source_api_admission_external_engine_invoked",
            "generated_source_api_admission_fallback_execution_allowed",
        )
        if not all(self.capability.field(key) is not None for key in keys):
            return False
        return (
            self.capability.envelope.field_bool(keys[0], True) is False
            and self.capability.envelope.field_bool(keys[1], True) is False
            and self.capability.envelope.field_bool(keys[2], True) is False
            and all(self.row(row_id).no_fallback_no_external_engine for row_id in self.row_order)
        )

    @property
    def broad_sql_dataframe_claim_allowed(self) -> bool:
        """Whether broad SQL/DataFrame generated-output claims are allowed."""

        return (
            self.capability.envelope.field_bool(
                "generated_source_api_admission_broad_sql_dataframe_claim_allowed",
                False,
            )
            is True
        )

    def row(self, row_id: str) -> GeneratedSourceApiAdmissionRow:
        """Return one source-free API admission row by ID."""

        normalized = row_id.strip().lower().replace("-", "_")
        if normalized not in self.row_order:
            raise KeyError(f"source-free generated-output admission row {row_id!r} is not present")
        return GeneratedSourceApiAdmissionRow(
            row_id=normalized,
            support_status=self.capability.field(f"{normalized}_support_status"),
            runtime_execution=self.capability.envelope.field_bool(
                f"{normalized}_runtime_execution"
            ),
            data_read=self.capability.envelope.field_bool(f"{normalized}_data_read"),
            write_io=self.capability.envelope.field_bool(f"{normalized}_write_io"),
            source_io_performed=self.capability.envelope.field_bool(
                f"{normalized}_source_io_performed"
            ),
            generated_source_created=self.capability.envelope.field_bool(
                f"{normalized}_generated_source_created"
            ),
            blocker_id=self.capability.field(f"{normalized}_blocker_id"),
            required_evidence=_split_csv(
                self.capability.field(f"{normalized}_required_evidence")
            ),
            claim_gate_status=self.capability.field(f"{normalized}_claim_gate_status"),
            fallback_attempted=self.capability.envelope.field_bool(
                f"{normalized}_fallback_attempted"
            ),
            external_engine_invoked=self.capability.envelope.field_bool(
                f"{normalized}_external_engine_invoked"
            ),
            fallback_execution_allowed=self.capability.envelope.field_bool(
                f"{normalized}_fallback_execution_allowed"
            ),
        )


@dataclass(frozen=True, slots=True)
class GeneratedSourceEvidenceAlignmentRow:
    """One generated-source cross-surface alignment row."""

    row_id: str
    support_status: str | None
    source_free_case: str | None
    runtime_execution: bool | None
    generated_source_certificate_status: str | None
    output_native_io_certificate_status: str | None
    openlineage_facet_status: str | None
    opentelemetry_span_status: str | None
    bayesian_confidence_status: str | None
    foundry_boundary_ref: str | None
    blocker_id: str | None
    required_evidence: tuple[str, ...]
    claim_gate_status: str | None
    fallback_attempted: bool | None
    external_engine_invoked: bool | None

    @property
    def no_fallback_no_external_engine(self) -> bool:
        """Whether this row preserves no fallback and no external engine execution."""

        return self.fallback_attempted is False and self.external_engine_invoked is False


@dataclass(frozen=True, slots=True)
class GeneratedSourceEvidenceAlignmentReport:
    """Typed view over GAR-NOVEL-1A generated-source evidence alignment fields."""

    capability: "CapabilityView"

    @property
    def schema_version(self) -> str | None:
        """Return the generated-source evidence alignment schema version."""

        return self.capability.field("generated_source_evidence_alignment_schema_version")

    @property
    def report_id(self) -> str | None:
        """Return the generated-source evidence alignment report identifier."""

        return self.capability.field("generated_source_evidence_alignment_report_id")

    @property
    def docs_ref(self) -> str | None:
        """Return the architecture document that owns the alignment model."""

        return self.capability.field("generated_source_evidence_alignment_docs_ref")

    @property
    def row_order(self) -> tuple[str, ...]:
        """Return alignment row IDs in stable order."""

        return _split_csv(
            self.capability.field("generated_source_evidence_alignment_row_order")
        )

    @property
    def present(self) -> bool:
        """Whether this capability exposes the GAR-NOVEL-1A alignment report."""

        return self.schema_version is not None

    @property
    def openlineage_export_enabled(self) -> bool:
        """Whether OpenLineage event export is enabled by this capability view."""

        return (
            self.capability.envelope.field_bool(
                "generated_source_evidence_alignment_openlineage_export_enabled",
                False,
            )
            is True
        )

    @property
    def opentelemetry_export_enabled(self) -> bool:
        """Whether OpenTelemetry export is enabled by this capability view."""

        return (
            self.capability.envelope.field_bool(
                "generated_source_evidence_alignment_opentelemetry_export_enabled",
                False,
            )
            is True
        )

    @property
    def opentelemetry_network_exporter_enabled(self) -> bool:
        """Whether an OpenTelemetry network exporter is enabled."""

        return (
            self.capability.envelope.field_bool(
                "generated_source_evidence_alignment_opentelemetry_network_exporter_enabled",
                False,
            )
            is True
        )

    @property
    def bayesian_confidence_enabled(self) -> bool:
        """Whether Bayesian claim-confidence runtime decisioning is enabled."""

        return (
            self.capability.envelope.field_bool(
                "generated_source_evidence_alignment_bayesian_confidence_enabled",
                False,
            )
            is True
        )

    @property
    def all_no_fallback_no_external_engine(self) -> bool:
        """Whether the alignment report and rows preserve no-fallback policy."""

        keys = (
            "generated_source_evidence_alignment_fallback_attempted",
            "generated_source_evidence_alignment_external_engine_invoked",
            "generated_source_evidence_alignment_all_rows_no_fallback_no_external_engine",
        )
        return (
            self.capability.envelope.field_bool(keys[0], True) is False
            and self.capability.envelope.field_bool(keys[1], True) is False
            and self.capability.envelope.field_bool(keys[2], False) is True
            and all(self.row(row_id).no_fallback_no_external_engine for row_id in self.row_order)
        )

    @property
    def claim_gate_status(self) -> str | None:
        """Return the alignment-level claim gate status."""

        return self.capability.field("generated_source_evidence_alignment_claim_gate_status")

    def row(self, row_id: str) -> GeneratedSourceEvidenceAlignmentRow:
        """Return one generated-source evidence alignment row."""

        normalized = row_id.strip().lower().replace("-", "_")
        if normalized not in self.row_order:
            raise KeyError(
                f"generated-source evidence alignment row {row_id!r} is not present"
            )
        prefix = f"generated_source_evidence_alignment_row_{normalized}"
        return GeneratedSourceEvidenceAlignmentRow(
            row_id=normalized,
            support_status=self.capability.field(f"{prefix}_support_status"),
            source_free_case=self.capability.field(f"{prefix}_source_free_case"),
            runtime_execution=self.capability.envelope.field_bool(
                f"{prefix}_runtime_execution"
            ),
            generated_source_certificate_status=self.capability.field(
                f"{prefix}_generated_source_certificate_status"
            ),
            output_native_io_certificate_status=self.capability.field(
                f"{prefix}_output_native_io_certificate_status"
            ),
            openlineage_facet_status=self.capability.field(
                f"{prefix}_openlineage_facet_status"
            ),
            opentelemetry_span_status=self.capability.field(
                f"{prefix}_opentelemetry_span_status"
            ),
            bayesian_confidence_status=self.capability.field(
                f"{prefix}_bayesian_confidence_status"
            ),
            foundry_boundary_ref=self.capability.field(f"{prefix}_foundry_boundary_ref"),
            blocker_id=self.capability.field(f"{prefix}_blocker_id"),
            required_evidence=_split_csv(self.capability.field(f"{prefix}_required_evidence")),
            claim_gate_status=self.capability.field(f"{prefix}_claim_gate_status"),
            fallback_attempted=self.capability.envelope.field_bool(
                f"{prefix}_fallback_attempted"
            ),
            external_engine_invoked=self.capability.envelope.field_bool(
                f"{prefix}_external_engine_invoked"
            ),
        )


@dataclass(frozen=True, slots=True)
class OpenLineageFacetMappingRow:
    """One report-only ShardLoom-owned OpenLineage custom facet mapping row."""

    row_id: str
    facet_name: str | None
    facet_key: str | None
    openlineage_entity: str | None
    shardloom_evidence_fields: tuple[str, ...]
    schema_url_placeholder: str | None
    schema_version: str | None
    producer: str | None
    facet_status: str | None
    export_enabled: bool | None
    event_emitted: bool | None
    network_call_performed: bool | None
    redaction_required: bool | None
    retention_policy_required: bool | None
    claim_gate_status: str | None
    claim_boundary: str | None
    fallback_attempted: bool | None
    external_engine_invoked: bool | None

    @property
    def report_only_no_export(self) -> bool:
        """Whether this facet row is a schema placeholder with no export effects."""

        return (
            self.facet_status == "report_only_schema_placeholder"
            and self.export_enabled is False
            and self.event_emitted is False
            and self.network_call_performed is False
        )

    @property
    def no_fallback_no_external_engine(self) -> bool:
        """Whether this row preserves no fallback and no external engine execution."""

        return self.fallback_attempted is False and self.external_engine_invoked is False


@dataclass(frozen=True, slots=True)
class OpenLineageFacetMappingReport:
    """Typed view over GAR-NOVEL-1B OpenLineage facet mapping fields."""

    capability: "CapabilityView"

    @property
    def schema_version(self) -> str | None:
        """Return the report schema version."""

        return self.capability.field("openlineage_facet_mapping_schema_version")

    @property
    def report_id(self) -> str | None:
        """Return the report identifier."""

        return self.capability.field("openlineage_facet_mapping_report_id")

    @property
    def gar_id(self) -> str | None:
        """Return the GAR item that owns this report."""

        return self.capability.field("openlineage_facet_mapping_gar_id")

    @property
    def docs_ref(self) -> str | None:
        """Return the architecture document that owns the mapping."""

        return self.capability.field("openlineage_facet_mapping_docs_ref")

    @property
    def row_order(self) -> tuple[str, ...]:
        """Return facet mapping row IDs in stable order."""

        return _split_csv(self.capability.field("openlineage_facet_mapping_row_order"))

    @property
    def present(self) -> bool:
        """Whether this capability exposes the GAR-NOVEL-1B mapping report."""

        return self.schema_version is not None

    @property
    def export_enabled(self) -> bool:
        """Whether OpenLineage export is enabled by this capability view."""

        return (
            self.capability.envelope.field_bool(
                "openlineage_facet_mapping_export_enabled",
                False,
            )
            is True
        )

    @property
    def event_emitted(self) -> bool:
        """Whether this report emitted an OpenLineage event."""

        return (
            self.capability.envelope.field_bool(
                "openlineage_facet_mapping_event_emitted",
                False,
            )
            is True
        )

    @property
    def network_call_performed(self) -> bool:
        """Whether this report performed a network call."""

        return (
            self.capability.envelope.field_bool(
                "openlineage_facet_mapping_network_call_performed",
                False,
            )
            is True
        )

    @property
    def schema_published(self) -> bool:
        """Whether public OpenLineage facet schemas have been published."""

        return (
            self.capability.envelope.field_bool(
                "openlineage_facet_mapping_schema_published",
                False,
            )
            is True
        )

    @property
    def all_rows_report_only(self) -> bool:
        """Whether all row mappings are report-only no-export placeholders."""

        return (
            self.capability.envelope.field_bool(
                "openlineage_facet_mapping_all_rows_report_only",
                False,
            )
            is True
            and all(self.row(row_id).report_only_no_export for row_id in self.row_order)
        )

    @property
    def all_no_fallback_no_external_engine(self) -> bool:
        """Whether the report and all rows preserve no-fallback policy."""

        return (
            self.capability.envelope.field_bool(
                "openlineage_facet_mapping_all_rows_no_fallback_no_external_engine",
                False,
            )
            is True
            and all(self.row(row_id).no_fallback_no_external_engine for row_id in self.row_order)
        )

    @property
    def claim_gate_status(self) -> str | None:
        """Return the mapping-level claim gate status."""

        return self.capability.field("openlineage_facet_mapping_claim_gate_status")

    def row(self, row_id: str) -> OpenLineageFacetMappingRow:
        """Return one OpenLineage facet mapping row."""

        normalized = row_id.strip().lower().replace("-", "_")
        if normalized not in self.row_order:
            raise KeyError(f"OpenLineage facet mapping row {row_id!r} is not present")
        prefix = f"openlineage_facet_mapping_row_{normalized}"
        return OpenLineageFacetMappingRow(
            row_id=normalized,
            facet_name=self.capability.field(f"{prefix}_facet_name"),
            facet_key=self.capability.field(f"{prefix}_facet_key"),
            openlineage_entity=self.capability.field(f"{prefix}_openlineage_entity"),
            shardloom_evidence_fields=_split_csv(
                self.capability.field(f"{prefix}_shardloom_evidence_fields")
            ),
            schema_url_placeholder=self.capability.field(
                f"{prefix}_schema_url_placeholder"
            ),
            schema_version=self.capability.field(f"{prefix}_schema_version"),
            producer=self.capability.field(f"{prefix}_producer"),
            facet_status=self.capability.field(f"{prefix}_facet_status"),
            export_enabled=self.capability.envelope.field_bool(
                f"{prefix}_export_enabled"
            ),
            event_emitted=self.capability.envelope.field_bool(
                f"{prefix}_event_emitted"
            ),
            network_call_performed=self.capability.envelope.field_bool(
                f"{prefix}_network_call_performed"
            ),
            redaction_required=self.capability.envelope.field_bool(
                f"{prefix}_redaction_required"
            ),
            retention_policy_required=self.capability.envelope.field_bool(
                f"{prefix}_retention_policy_required"
            ),
            claim_gate_status=self.capability.field(f"{prefix}_claim_gate_status"),
            claim_boundary=self.capability.field(f"{prefix}_claim_boundary"),
            fallback_attempted=self.capability.envelope.field_bool(
                f"{prefix}_fallback_attempted"
            ),
            external_engine_invoked=self.capability.envelope.field_bool(
                f"{prefix}_external_engine_invoked"
            ),
        )


@dataclass(frozen=True, slots=True)
class OpenTelemetryTraceExportSpanRow:
    """One report-only OpenTelemetry span mapping row."""

    row_id: str
    span_name: str | None
    span_kind: str | None
    timing_fields: tuple[str, ...]
    shardloom_attribute_allowlist: tuple[str, ...]
    redaction_policy: str | None
    sensitive_fields: tuple[str, ...]
    metric_refs: tuple[str, ...]
    span_status: str | None
    export_enabled: bool | None
    span_emitted: bool | None
    metric_emitted: bool | None
    log_emitted: bool | None
    network_exporter_enabled: bool | None
    redaction_required: bool | None
    retention_policy_required: bool | None
    claim_gate_status: str | None
    claim_boundary: str | None
    fallback_attempted: bool | None
    external_engine_invoked: bool | None

    @property
    def report_only_no_export(self) -> bool:
        """Whether this row is a non-emitting report-only span placeholder."""

        return (
            self.span_status == "report_only_not_emitted"
            and self.export_enabled is False
            and self.span_emitted is False
            and self.metric_emitted is False
            and self.log_emitted is False
            and self.network_exporter_enabled is False
        )

    @property
    def no_fallback_no_external_engine(self) -> bool:
        """Whether this row preserves no fallback and no external engine execution."""

        return self.fallback_attempted is False and self.external_engine_invoked is False


@dataclass(frozen=True, slots=True)
class OpenTelemetryTraceExportContractReport:
    """Typed view over GAR-NOVEL-1C OpenTelemetry trace-export contract fields."""

    capability: "CapabilityView"

    @property
    def schema_version(self) -> str | None:
        """Return the OpenTelemetry trace-export contract schema version."""

        return self.capability.field("opentelemetry_trace_export_schema_version")

    @property
    def report_id(self) -> str | None:
        """Return the report identifier."""

        return self.capability.field("opentelemetry_trace_export_report_id")

    @property
    def gar_id(self) -> str | None:
        """Return the GAR item that owns this report."""

        return self.capability.field("opentelemetry_trace_export_gar_id")

    @property
    def row_order(self) -> tuple[str, ...]:
        """Return span mapping row IDs in stable order."""

        return _split_csv(self.capability.field("opentelemetry_trace_export_row_order"))

    @property
    def present(self) -> bool:
        """Whether this capability exposes the GAR-NOVEL-1C contract."""

        return self.schema_version is not None

    @property
    def trace_export_enabled(self) -> bool:
        """Whether trace export is enabled by this capability view."""

        return (
            self.capability.envelope.field_bool(
                "opentelemetry_trace_export_trace_export_enabled",
                False,
            )
            is True
        )

    @property
    def metric_export_enabled(self) -> bool:
        """Whether metric export is enabled by this capability view."""

        return (
            self.capability.envelope.field_bool(
                "opentelemetry_trace_export_metric_export_enabled",
                False,
            )
            is True
        )

    @property
    def log_export_enabled(self) -> bool:
        """Whether log export is enabled by this capability view."""

        return (
            self.capability.envelope.field_bool(
                "opentelemetry_trace_export_log_export_enabled",
                False,
            )
            is True
        )

    @property
    def network_exporter_enabled(self) -> bool:
        """Whether any network exporter is enabled."""

        return (
            self.capability.envelope.field_bool(
                "opentelemetry_trace_export_network_exporter_enabled",
                False,
            )
            is True
        )

    @property
    def otlp_exporter_configured(self) -> bool:
        """Whether an OTLP exporter is configured."""

        return (
            self.capability.envelope.field_bool(
                "opentelemetry_trace_export_otlp_exporter_configured",
                False,
            )
            is True
        )

    @property
    def trace_emitted(self) -> bool:
        """Whether this report emitted trace data."""

        return (
            self.capability.envelope.field_bool(
                "opentelemetry_trace_export_trace_emitted",
                False,
            )
            is True
        )

    @property
    def network_call_performed(self) -> bool:
        """Whether this report performed a network call."""

        return (
            self.capability.envelope.field_bool(
                "opentelemetry_trace_export_network_call_performed",
                False,
            )
            is True
        )

    @property
    def all_rows_report_only(self) -> bool:
        """Whether all rows are report-only non-exporting span placeholders."""

        return (
            self.capability.envelope.field_bool(
                "opentelemetry_trace_export_all_rows_report_only",
                False,
            )
            is True
            and all(self.row(row_id).report_only_no_export for row_id in self.row_order)
        )

    @property
    def all_no_fallback_no_external_engine(self) -> bool:
        """Whether the report and all rows preserve no-fallback policy."""

        return (
            self.capability.envelope.field_bool(
                "opentelemetry_trace_export_all_rows_no_fallback_no_external_engine",
                False,
            )
            is True
            and all(self.row(row_id).no_fallback_no_external_engine for row_id in self.row_order)
        )

    @property
    def no_export_side_effects(self) -> bool:
        """Whether the report has no exporter/backend/runtime side effects."""

        return (
            self.capability.envelope.field_bool(
                "opentelemetry_trace_export_no_export_side_effects",
                False,
            )
            is True
        )

    @property
    def claim_gate_status(self) -> str | None:
        """Return the mapping-level claim gate status."""

        return self.capability.field("opentelemetry_trace_export_claim_gate_status")

    def row(self, row_id: str) -> OpenTelemetryTraceExportSpanRow:
        """Return one OpenTelemetry span mapping row."""

        normalized = row_id.strip().lower().replace("-", "_")
        if normalized not in self.row_order:
            raise KeyError(f"OpenTelemetry trace export row {row_id!r} is not present")
        prefix = f"opentelemetry_trace_export_span_{normalized}"
        return OpenTelemetryTraceExportSpanRow(
            row_id=normalized,
            span_name=self.capability.field(f"{prefix}_span_name"),
            span_kind=self.capability.field(f"{prefix}_span_kind"),
            timing_fields=_split_csv(self.capability.field(f"{prefix}_timing_fields")),
            shardloom_attribute_allowlist=_split_csv(
                self.capability.field(f"{prefix}_shardloom_attribute_allowlist")
            ),
            redaction_policy=self.capability.field(f"{prefix}_redaction_policy"),
            sensitive_fields=_split_csv(self.capability.field(f"{prefix}_sensitive_fields")),
            metric_refs=_split_csv(self.capability.field(f"{prefix}_metric_refs")),
            span_status=self.capability.field(f"{prefix}_span_status"),
            export_enabled=self.capability.envelope.field_bool(
                f"{prefix}_export_enabled"
            ),
            span_emitted=self.capability.envelope.field_bool(f"{prefix}_span_emitted"),
            metric_emitted=self.capability.envelope.field_bool(
                f"{prefix}_metric_emitted"
            ),
            log_emitted=self.capability.envelope.field_bool(f"{prefix}_log_emitted"),
            network_exporter_enabled=self.capability.envelope.field_bool(
                f"{prefix}_network_exporter_enabled"
            ),
            redaction_required=self.capability.envelope.field_bool(
                f"{prefix}_redaction_required"
            ),
            retention_policy_required=self.capability.envelope.field_bool(
                f"{prefix}_retention_policy_required"
            ),
            claim_gate_status=self.capability.field(f"{prefix}_claim_gate_status"),
            claim_boundary=self.capability.field(f"{prefix}_claim_boundary"),
            fallback_attempted=self.capability.envelope.field_bool(
                f"{prefix}_fallback_attempted"
            ),
            external_engine_invoked=self.capability.envelope.field_bool(
                f"{prefix}_external_engine_invoked"
            ),
        )


@dataclass(frozen=True, slots=True)
class UniversalCompatibilityRow:
    """One row from the universal source/sink compatibility scoreboard."""

    surface_id: str
    surface: str | None
    surface_family: str | None
    direction: str | None
    support_status: str | None
    runtime_supported: bool | None
    smoke_supported: bool | None
    report_only: bool | None
    credential_required: bool | None
    network_required: bool | None
    source_io_performed: bool | None
    output_io_performed: bool | None
    native_io_certificate_status: str | None
    generated_source_certificate_status: str | None
    fallback_attempted: bool | None
    external_engine_invoked: bool | None
    claim_gate_status: str | None
    blocker_id: str | None
    required_future_evidence: tuple[str, ...]
    claim_boundary: str | None

    @property
    def supported_for_runtime_claims(self) -> bool:
        """Whether this row can be treated as a runtime support claim."""

        return self.support_status == "runtime-supported" and self.runtime_supported is True

    @property
    def blocked_or_report_only(self) -> bool:
        """Whether this row is deliberately not runtime-supported."""

        return self.support_status in {"blocked", "report-only", "not-planned"}

    @property
    def no_fallback_no_external_engine(self) -> bool:
        """Whether the row preserves ShardLoom's no-fallback boundary."""

        return self.fallback_attempted is False and self.external_engine_invoked is False


@dataclass(frozen=True, slots=True)
class SourceFreeGeneratedOutputCompatibilityRow:
    """One compatibility-level source-free generated-output admission row."""

    row_id: str
    user_visible_surface: str | None
    surface_family: str | None
    support_status: str | None
    runtime_execution: bool | None
    data_read: bool | None
    write_io: bool | None
    source_io_performed: bool | None
    generated_source_created: bool | None
    output_io_performed: bool | None
    source_native_io_certificate_status: str | None
    output_native_io_certificate_status: str | None
    generated_source_certificate_status: str | None
    fallback_attempted: bool | None
    external_engine_invoked: bool | None
    blocker_id: str | None
    required_evidence: tuple[str, ...]
    claim_gate_status: str | None
    claim_boundary: str | None

    @property
    def no_fallback_no_external_engine(self) -> bool:
        """Whether this row preserves no fallback and no external engine invocation."""

        return self.fallback_attempted is False and self.external_engine_invoked is False

    @property
    def fixture_smoke_supported(self) -> bool:
        """Whether this row is a scoped local generated-output fixture surface."""

        return self.support_status == "smoke-supported"

    @property
    def runtime_supported(self) -> bool:
        """Whether this row is a generated-output runtime surface."""

        return self.support_status == "runtime-supported"

    @property
    def report_only(self) -> bool:
        """Whether this row is capability/report vocabulary only."""

        return self.support_status == "report-only"


@dataclass(frozen=True, slots=True)
class SourceFreeGeneratedOutputCompatibilityContract:
    """Compatibility scoreboard projection for source-free generated-output surfaces."""

    capability: "CapabilityView"

    @property
    def schema_version(self) -> str | None:
        """Return the generated-output compatibility contract schema version."""

        return self.capability.field(
            "universal_compatibility_generated_output_contract_schema_version"
        )

    @property
    def contract_id(self) -> str | None:
        """Return the generated-output compatibility contract identifier."""

        return self.capability.field("universal_compatibility_generated_output_contract_id")

    @property
    def row_order(self) -> tuple[str, ...]:
        """Return source-free generated-output rows in stable order."""

        return _split_csv(self.capability.field("universal_compatibility_generated_output_row_order"))

    @property
    def python_row_order(self) -> tuple[str, ...]:
        """Return Python generated-output compatibility rows."""

        return _split_csv(
            self.capability.field("universal_compatibility_generated_output_python_row_order")
        )

    @property
    def sql_row_order(self) -> tuple[str, ...]:
        """Return SQL source-free generated-output compatibility rows."""

        return _split_csv(
            self.capability.field("universal_compatibility_generated_output_sql_row_order")
        )

    @property
    def dataframe_row_order(self) -> tuple[str, ...]:
        """Return DataFrame source-free generated-output compatibility rows."""

        return _split_csv(
            self.capability.field("universal_compatibility_generated_output_dataframe_row_order")
        )

    @property
    def platform_row_order(self) -> tuple[str, ...]:
        """Return platform-adjacent generated-output proof and blocker rows."""

        return _split_csv(
            self.capability.field("universal_compatibility_generated_output_platform_row_order")
        )

    @property
    def rows(self) -> tuple[SourceFreeGeneratedOutputCompatibilityRow, ...]:
        """Return all source-free generated-output compatibility rows."""

        return tuple(self.row(row_id) for row_id in self.row_order)

    @property
    def claim_gate_status(self) -> str | None:
        """Return the generated-output compatibility claim gate status."""

        return self.capability.field("universal_compatibility_generated_output_claim_gate_status")

    @property
    def no_dataset_smoke_separate(self) -> bool:
        """Whether no-dataset smoke remains separate from generated-output execution."""

        return (
            self.capability.envelope.field_bool(
                "universal_compatibility_generated_output_no_dataset_smoke_separate",
                False,
            )
            is True
        )

    @property
    def local_output_only(self) -> bool:
        """Whether generated-output support remains local-output-only."""

        return (
            self.capability.envelope.field_bool(
                "universal_compatibility_generated_output_local_output_only",
                False,
            )
            is True
        )

    @property
    def output_certificate_required(self) -> bool:
        """Whether generated-output data claims require output Native I/O evidence."""

        return (
            self.capability.envelope.field_bool(
                "universal_compatibility_generated_output_output_certificate_required",
                False,
            )
            is True
        )

    @property
    def object_store_runtime_supported(self) -> bool:
        """Whether live object-store generated-output runtime is supported."""

        return (
            self.capability.envelope.field_bool(
                "universal_compatibility_generated_output_object_store_runtime_supported",
                False,
            )
            is True
        )

    @property
    def object_store_local_emulator_runtime_supported(self) -> bool:
        """Whether scoped local-emulator object-store generated-output proof is supported."""

        return (
            self.capability.envelope.field_bool(
                "universal_compatibility_generated_output_object_store_local_emulator_runtime_supported",
                False,
            )
            is True
        )

    @property
    def foundry_runtime_supported(self) -> bool:
        """Whether real Foundry generated-output runtime is supported."""

        return (
            self.capability.envelope.field_bool(
                "universal_compatibility_generated_output_foundry_runtime_supported",
                False,
            )
            is True
        )

    @property
    def foundry_style_runtime_supported(self) -> bool:
        """Whether local Foundry-style generated-output proof is supported."""

        return (
            self.capability.envelope.field_bool(
                "universal_compatibility_generated_output_foundry_style_runtime_supported",
                False,
            )
            is True
        )

    @property
    def live_platform_api_supported(self) -> bool:
        """Whether live platform APIs are supported for generated output."""

        return (
            self.capability.envelope.field_bool(
                "universal_compatibility_generated_output_live_platform_api_supported",
                False,
            )
            is True
        )

    @property
    def broad_sql_dataframe_claim_allowed(self) -> bool:
        """Whether broad SQL/DataFrame generated-output claims are allowed."""

        return (
            self.capability.envelope.field_bool(
                "universal_compatibility_generated_output_broad_sql_dataframe_claim_allowed",
                False,
            )
            is True
        )

    @property
    def all_no_fallback_no_external_engine(self) -> bool:
        """Whether every row preserves no fallback and no external engine invocation."""

        return (
            self.capability.envelope.field_bool(
                "universal_compatibility_generated_output_all_rows_fallback_attempted_false",
                False,
            )
            is True
            and self.capability.envelope.field_bool(
                "universal_compatibility_generated_output_all_rows_external_engine_invoked_false",
                False,
            )
            is True
            and all(row.no_fallback_no_external_engine for row in self.rows)
        )

    def row(self, row_id: str) -> SourceFreeGeneratedOutputCompatibilityRow:
        """Return one source-free generated-output compatibility row."""

        normalized = row_id.strip().lower().replace("-", "_")
        if normalized not in self.row_order:
            raise KeyError(f"source-free generated-output row {row_id!r} is not present")
        prefix = f"universal_compatibility_generated_output_row_{normalized}"
        return SourceFreeGeneratedOutputCompatibilityRow(
            row_id=normalized,
            user_visible_surface=self.capability.field(f"{prefix}_user_visible_surface"),
            surface_family=self.capability.field(f"{prefix}_surface_family"),
            support_status=self.capability.field(f"{prefix}_support_status"),
            runtime_execution=self.capability.envelope.field_bool(
                f"{prefix}_runtime_execution"
            ),
            data_read=self.capability.envelope.field_bool(f"{prefix}_data_read"),
            write_io=self.capability.envelope.field_bool(f"{prefix}_write_io"),
            source_io_performed=self.capability.envelope.field_bool(
                f"{prefix}_source_io_performed"
            ),
            generated_source_created=self.capability.envelope.field_bool(
                f"{prefix}_generated_source_created"
            ),
            output_io_performed=self.capability.envelope.field_bool(
                f"{prefix}_output_io_performed"
            ),
            source_native_io_certificate_status=self.capability.field(
                f"{prefix}_source_native_io_certificate_status"
            ),
            output_native_io_certificate_status=self.capability.field(
                f"{prefix}_output_native_io_certificate_status"
            ),
            generated_source_certificate_status=self.capability.field(
                f"{prefix}_generated_source_certificate_status"
            ),
            fallback_attempted=self.capability.envelope.field_bool(
                f"{prefix}_fallback_attempted"
            ),
            external_engine_invoked=self.capability.envelope.field_bool(
                f"{prefix}_external_engine_invoked"
            ),
            blocker_id=self.capability.field(f"{prefix}_blocker_id"),
            required_evidence=_split_csv(self.capability.field(f"{prefix}_required_evidence")),
            claim_gate_status=self.capability.field(f"{prefix}_claim_gate_status"),
            claim_boundary=self.capability.field(f"{prefix}_claim_boundary"),
        )


@dataclass(frozen=True, slots=True)
class ObjectStoreAdmissionLadderRow:
    """One S3/GCS/ADLS object-store admission ladder row."""

    row_id: str
    provider_scope: str | None
    stage: str | None
    support_status: str | None
    credential_policy_status: str | None
    credential_resolution_performed: bool | None
    network_probe_allowed: bool | None
    provider_probe_allowed: bool | None
    byte_range_read_allowed: bool | None
    full_file_read_allowed: bool | None
    local_cache_allowed: bool | None
    write_io_allowed: bool | None
    commit_protocol_allowed: bool | None
    object_store_io: bool | None
    write_io: bool | None
    native_io_certificate_status: str | None
    fallback_attempted: bool | None
    external_engine_invoked: bool | None
    blocker_id: str | None
    required_evidence: tuple[str, ...]
    claim_gate_status: str | None
    claim_boundary: str | None

    @property
    def no_effects_no_fallback(self) -> bool:
        """Whether the ladder row remains side-effect-free and fallback-free."""

        return (
            self.credential_resolution_performed is False
            and self.network_probe_allowed is False
            and self.provider_probe_allowed is False
            and self.byte_range_read_allowed is False
            and self.full_file_read_allowed is False
            and self.local_cache_allowed is False
            and self.write_io_allowed is False
            and self.commit_protocol_allowed is False
            and self.object_store_io is False
            and self.write_io is False
            and self.fallback_attempted is False
            and self.external_engine_invoked is False
        )


@dataclass(frozen=True, slots=True)
class ObjectStoreAdmissionLadder:
    """Compatibility scoreboard projection for object-store runtime admission."""

    capability: "CapabilityView"

    @property
    def schema_version(self) -> str | None:
        """Return the object-store admission ladder schema version."""

        return self.capability.field("universal_compatibility_object_store_ladder_schema_version")

    @property
    def ladder_id(self) -> str | None:
        """Return the object-store admission ladder identifier."""

        return self.capability.field("universal_compatibility_object_store_ladder_id")

    @property
    def provider_scope(self) -> tuple[str, ...]:
        """Return providers covered by this ladder."""

        return _split_csv(self.capability.field("universal_compatibility_object_store_ladder_provider_scope"))

    @property
    def row_order(self) -> tuple[str, ...]:
        """Return admission ladder rows in stable order."""

        return _split_csv(self.capability.field("universal_compatibility_object_store_ladder_row_order"))

    @property
    def rows(self) -> tuple[ObjectStoreAdmissionLadderRow, ...]:
        """Return all object-store admission ladder rows."""

        return tuple(self.row(row_id) for row_id in self.row_order)

    @property
    def runtime_supported(self) -> bool:
        """Whether object-store runtime is supported by this ladder."""

        return (
            self.capability.envelope.field_bool(
                "universal_compatibility_object_store_ladder_runtime_supported",
                False,
            )
            is True
        )

    @property
    def public_no_credential_read_supported(self) -> bool:
        """Whether the public no-credential fixture profile is admitted."""

        return (
            self.capability.envelope.field_bool(
                "universal_compatibility_object_store_ladder_public_no_credential_read_supported",
                False,
            )
            is True
        )

    @property
    def all_rows_no_effects(self) -> bool:
        """Whether every ladder row preserves no-effects/no-fallback posture."""

        return (
            self.capability.envelope.field_bool(
                "universal_compatibility_object_store_ladder_all_rows_no_effects",
                False,
            )
            is True
            and all(row.no_effects_no_fallback for row in self.rows)
        )

    @property
    def all_live_provider_effects_disabled(self) -> bool:
        """Whether live provider credential/network/cache/write effects stay disabled."""

        return (
            self.capability.envelope.field_bool(
                "universal_compatibility_object_store_ladder_all_live_provider_effects_disabled",
                False,
            )
            is True
        )

    @property
    def all_no_fallback_no_external_engine(self) -> bool:
        """Whether every ladder row preserves no-fallback/no-external-engine posture."""

        return (
            self.capability.envelope.field_bool(
                "universal_compatibility_object_store_ladder_all_rows_no_fallback_no_external_engine",
                False,
            )
            is True
        )

    def row(self, row_id: str) -> ObjectStoreAdmissionLadderRow:
        """Return one object-store admission ladder row."""

        normalized = row_id.strip().lower().replace("-", "_")
        if normalized not in self.row_order:
            raise KeyError(f"object-store admission ladder row {row_id!r} is not present")
        prefix = f"universal_compatibility_object_store_ladder_row_{normalized}"
        return ObjectStoreAdmissionLadderRow(
            row_id=normalized,
            provider_scope=self.capability.field(f"{prefix}_provider_scope"),
            stage=self.capability.field(f"{prefix}_stage"),
            support_status=self.capability.field(f"{prefix}_support_status"),
            credential_policy_status=self.capability.field(f"{prefix}_credential_policy_status"),
            credential_resolution_performed=self.capability.envelope.field_bool(
                f"{prefix}_credential_resolution_performed"
            ),
            network_probe_allowed=self.capability.envelope.field_bool(
                f"{prefix}_network_probe_allowed"
            ),
            provider_probe_allowed=self.capability.envelope.field_bool(
                f"{prefix}_provider_probe_allowed"
            ),
            byte_range_read_allowed=self.capability.envelope.field_bool(
                f"{prefix}_byte_range_read_allowed"
            ),
            full_file_read_allowed=self.capability.envelope.field_bool(
                f"{prefix}_full_file_read_allowed"
            ),
            local_cache_allowed=self.capability.envelope.field_bool(
                f"{prefix}_local_cache_allowed"
            ),
            write_io_allowed=self.capability.envelope.field_bool(f"{prefix}_write_io_allowed"),
            commit_protocol_allowed=self.capability.envelope.field_bool(
                f"{prefix}_commit_protocol_allowed"
            ),
            object_store_io=self.capability.envelope.field_bool(f"{prefix}_object_store_io"),
            write_io=self.capability.envelope.field_bool(f"{prefix}_write_io"),
            native_io_certificate_status=self.capability.field(
                f"{prefix}_native_io_certificate_status"
            ),
            fallback_attempted=self.capability.envelope.field_bool(
                f"{prefix}_fallback_attempted"
            ),
            external_engine_invoked=self.capability.envelope.field_bool(
                f"{prefix}_external_engine_invoked"
            ),
            blocker_id=self.capability.field(f"{prefix}_blocker_id"),
            required_evidence=_split_csv(self.capability.field(f"{prefix}_required_evidence")),
            claim_gate_status=self.capability.field(f"{prefix}_claim_gate_status"),
            claim_boundary=self.capability.field(f"{prefix}_claim_boundary"),
        )


@dataclass(frozen=True, slots=True)
class TableFormatBoundaryMatrixRow:
    """One Iceberg/Delta/Hudi table-format boundary matrix row."""

    row_id: str
    format_scope: str | None
    behavior: str | None
    support_status: str | None
    local_metadata_smoke_related: bool | None
    table_format_dependency_required: bool | None
    catalog_io_allowed: bool | None
    object_store_io_allowed: bool | None
    table_metadata_read_allowed: bool | None
    table_data_read_allowed: bool | None
    delete_tombstone_runtime_allowed: bool | None
    write_io_allowed: bool | None
    commit_allowed: bool | None
    rollback_allowed: bool | None
    native_io_certificate_status: str | None
    fallback_attempted: bool | None
    external_engine_invoked: bool | None
    blocker_id: str | None
    required_evidence: tuple[str, ...]
    claim_gate_status: str | None
    claim_boundary: str | None

    @property
    def no_io_no_fallback(self) -> bool:
        """Whether the row remains I/O-free and fallback-free."""

        return (
            self.catalog_io_allowed is False
            and self.object_store_io_allowed is False
            and self.table_metadata_read_allowed is False
            and self.table_data_read_allowed is False
            and self.delete_tombstone_runtime_allowed is False
            and self.write_io_allowed is False
            and self.commit_allowed is False
            and self.rollback_allowed is False
            and self.fallback_attempted is False
            and self.external_engine_invoked is False
        )


@dataclass(frozen=True, slots=True)
class TableFormatBoundaryMatrix:
    """Compatibility scoreboard projection for Iceberg/Delta/Hudi boundaries."""

    capability: "CapabilityView"

    @property
    def schema_version(self) -> str | None:
        """Return the table-format matrix schema version."""

        return self.capability.field("universal_compatibility_table_format_matrix_schema_version")

    @property
    def matrix_id(self) -> str | None:
        """Return the table-format matrix identifier."""

        return self.capability.field("universal_compatibility_table_format_matrix_id")

    @property
    def format_scope(self) -> tuple[str, ...]:
        """Return table formats covered by this matrix."""

        return _split_csv(self.capability.field("universal_compatibility_table_format_matrix_format_scope"))

    @property
    def row_order(self) -> tuple[str, ...]:
        """Return matrix rows in stable order."""

        return _split_csv(self.capability.field("universal_compatibility_table_format_matrix_row_order"))

    @property
    def rows(self) -> tuple[TableFormatBoundaryMatrixRow, ...]:
        """Return all table-format boundary rows."""

        return tuple(self.row(row_id) for row_id in self.row_order)

    @property
    def runtime_supported(self) -> bool:
        """Whether table-format runtime is supported by this matrix."""

        return (
            self.capability.envelope.field_bool(
                "universal_compatibility_table_format_matrix_runtime_supported",
                False,
            )
            is True
        )

    @property
    def local_metadata_smoke_available(self) -> bool:
        """Whether scoped local metadata smoke evidence exists."""

        return (
            self.capability.envelope.field_bool(
                "universal_compatibility_table_format_matrix_local_metadata_smoke_available",
                False,
            )
            is True
        )

    @property
    def all_rows_no_io_no_fallback(self) -> bool:
        """Whether every matrix row preserves no-I/O/no-fallback posture."""

        return (
            self.capability.envelope.field_bool(
                "universal_compatibility_table_format_matrix_all_rows_no_io_no_fallback",
                False,
            )
            is True
            and all(row.no_io_no_fallback for row in self.rows)
        )

    def row(self, row_id: str) -> TableFormatBoundaryMatrixRow:
        """Return one table-format matrix row."""

        normalized = row_id.strip().lower().replace("-", "_")
        if normalized not in self.row_order:
            raise KeyError(f"table-format boundary matrix row {row_id!r} is not present")
        prefix = f"universal_compatibility_table_format_matrix_row_{normalized}"
        return TableFormatBoundaryMatrixRow(
            row_id=normalized,
            format_scope=self.capability.field(f"{prefix}_format_scope"),
            behavior=self.capability.field(f"{prefix}_behavior"),
            support_status=self.capability.field(f"{prefix}_support_status"),
            local_metadata_smoke_related=self.capability.envelope.field_bool(
                f"{prefix}_local_metadata_smoke_related"
            ),
            table_format_dependency_required=self.capability.envelope.field_bool(
                f"{prefix}_table_format_dependency_required"
            ),
            catalog_io_allowed=self.capability.envelope.field_bool(
                f"{prefix}_catalog_io_allowed"
            ),
            object_store_io_allowed=self.capability.envelope.field_bool(
                f"{prefix}_object_store_io_allowed"
            ),
            table_metadata_read_allowed=self.capability.envelope.field_bool(
                f"{prefix}_table_metadata_read_allowed"
            ),
            table_data_read_allowed=self.capability.envelope.field_bool(
                f"{prefix}_table_data_read_allowed"
            ),
            delete_tombstone_runtime_allowed=self.capability.envelope.field_bool(
                f"{prefix}_delete_tombstone_runtime_allowed"
            ),
            write_io_allowed=self.capability.envelope.field_bool(f"{prefix}_write_io_allowed"),
            commit_allowed=self.capability.envelope.field_bool(f"{prefix}_commit_allowed"),
            rollback_allowed=self.capability.envelope.field_bool(f"{prefix}_rollback_allowed"),
            native_io_certificate_status=self.capability.field(
                f"{prefix}_native_io_certificate_status"
            ),
            fallback_attempted=self.capability.envelope.field_bool(
                f"{prefix}_fallback_attempted"
            ),
            external_engine_invoked=self.capability.envelope.field_bool(
                f"{prefix}_external_engine_invoked"
            ),
            blocker_id=self.capability.field(f"{prefix}_blocker_id"),
            required_evidence=_split_csv(self.capability.field(f"{prefix}_required_evidence")),
            claim_gate_status=self.capability.field(f"{prefix}_claim_gate_status"),
            claim_boundary=self.capability.field(f"{prefix}_claim_boundary"),
        )


@dataclass(frozen=True, slots=True)
class DatabaseWarehouseBoundaryMatrixRow:
    """One database/warehouse import-export boundary matrix row."""

    row_id: str
    endpoint_scope: str | None
    endpoint_family: str | None
    connector_type: str | None
    support_status: str | None
    credential_required: bool | None
    network_required: bool | None
    driver_dependency_required: bool | None
    credential_resolution_performed: bool | None
    network_probe_performed: bool | None
    driver_loaded: bool | None
    import_runtime_supported: bool | None
    export_runtime_supported: bool | None
    query_pushdown_supported: bool | None
    external_baseline_only: bool | None
    native_io_certificate_status: str | None
    fallback_attempted: bool | None
    external_engine_invoked: bool | None
    blocker_id: str | None
    required_evidence: tuple[str, ...]
    claim_gate_status: str | None
    claim_boundary: str | None

    @property
    def no_effects_no_fallback(self) -> bool:
        """Whether the row remains free of connector effects and fallback execution."""

        return (
            self.credential_resolution_performed is False
            and self.network_probe_performed is False
            and self.driver_loaded is False
            and self.import_runtime_supported is False
            and self.export_runtime_supported is False
            and self.query_pushdown_supported is False
            and self.fallback_attempted is False
            and self.external_engine_invoked is False
        )


@dataclass(frozen=True, slots=True)
class DatabaseWarehouseBoundaryMatrix:
    """Compatibility scoreboard projection for database/warehouse boundaries."""

    capability: "CapabilityView"

    @property
    def schema_version(self) -> str | None:
        """Return the database/warehouse matrix schema version."""

        return self.capability.field(
            "universal_compatibility_database_warehouse_matrix_schema_version"
        )

    @property
    def matrix_id(self) -> str | None:
        """Return the database/warehouse matrix identifier."""

        return self.capability.field("universal_compatibility_database_warehouse_matrix_id")

    @property
    def endpoint_scope(self) -> tuple[str, ...]:
        """Return database and warehouse endpoints covered by this matrix."""

        return _split_csv(
            self.capability.field(
                "universal_compatibility_database_warehouse_matrix_endpoint_scope"
            )
        )

    @property
    def row_order(self) -> tuple[str, ...]:
        """Return matrix rows in stable order."""

        return _split_csv(
            self.capability.field(
                "universal_compatibility_database_warehouse_matrix_row_order"
            )
        )

    @property
    def rows(self) -> tuple[DatabaseWarehouseBoundaryMatrixRow, ...]:
        """Return all database/warehouse boundary rows."""

        return tuple(self.row(row_id) for row_id in self.row_order)

    @property
    def runtime_supported(self) -> bool:
        """Whether database/warehouse connector runtime is supported by this matrix."""

        return (
            self.capability.envelope.field_bool(
                "universal_compatibility_database_warehouse_matrix_runtime_supported",
                False,
            )
            is True
        )

    @property
    def all_rows_no_effects(self) -> bool:
        """Whether every matrix row preserves no-effects/no-fallback posture."""

        return (
            self.capability.envelope.field_bool(
                "universal_compatibility_database_warehouse_matrix_all_rows_no_effects",
                False,
            )
            is True
            and all(row.no_effects_no_fallback for row in self.rows)
        )

    def row(self, row_id: str) -> DatabaseWarehouseBoundaryMatrixRow:
        """Return one database/warehouse matrix row."""

        normalized = row_id.strip().lower().replace("-", "_")
        if normalized not in self.row_order:
            raise KeyError(f"database/warehouse boundary matrix row {row_id!r} is not present")
        prefix = f"universal_compatibility_database_warehouse_matrix_row_{normalized}"
        return DatabaseWarehouseBoundaryMatrixRow(
            row_id=normalized,
            endpoint_scope=self.capability.field(f"{prefix}_endpoint_scope"),
            endpoint_family=self.capability.field(f"{prefix}_endpoint_family"),
            connector_type=self.capability.field(f"{prefix}_connector_type"),
            support_status=self.capability.field(f"{prefix}_support_status"),
            credential_required=self.capability.envelope.field_bool(
                f"{prefix}_credential_required"
            ),
            network_required=self.capability.envelope.field_bool(f"{prefix}_network_required"),
            driver_dependency_required=self.capability.envelope.field_bool(
                f"{prefix}_driver_dependency_required"
            ),
            credential_resolution_performed=self.capability.envelope.field_bool(
                f"{prefix}_credential_resolution_performed"
            ),
            network_probe_performed=self.capability.envelope.field_bool(
                f"{prefix}_network_probe_performed"
            ),
            driver_loaded=self.capability.envelope.field_bool(f"{prefix}_driver_loaded"),
            import_runtime_supported=self.capability.envelope.field_bool(
                f"{prefix}_import_runtime_supported"
            ),
            export_runtime_supported=self.capability.envelope.field_bool(
                f"{prefix}_export_runtime_supported"
            ),
            query_pushdown_supported=self.capability.envelope.field_bool(
                f"{prefix}_query_pushdown_supported"
            ),
            external_baseline_only=self.capability.envelope.field_bool(
                f"{prefix}_external_baseline_only"
            ),
            native_io_certificate_status=self.capability.field(
                f"{prefix}_native_io_certificate_status"
            ),
            fallback_attempted=self.capability.envelope.field_bool(
                f"{prefix}_fallback_attempted"
            ),
            external_engine_invoked=self.capability.envelope.field_bool(
                f"{prefix}_external_engine_invoked"
            ),
            blocker_id=self.capability.field(f"{prefix}_blocker_id"),
            required_evidence=_split_csv(self.capability.field(f"{prefix}_required_evidence")),
            claim_gate_status=self.capability.field(f"{prefix}_claim_gate_status"),
            claim_boundary=self.capability.field(f"{prefix}_claim_boundary"),
        )


@dataclass(frozen=True, slots=True)
class UniversalCompatibilityScoreboard:
    """Typed view over the universal source/sink compatibility scoreboard."""

    capability: "CapabilityView"

    @property
    def schema_version(self) -> str | None:
        """Return the scoreboard schema version."""

        return self.capability.field("universal_compatibility_scoreboard_schema_version")

    @property
    def scoreboard_id(self) -> str | None:
        """Return the scoreboard identifier."""

        return self.capability.field("universal_compatibility_scoreboard_id")

    @property
    def docs_ref(self) -> str | None:
        """Return the human-readable source document path."""

        return self.capability.field("universal_compatibility_scoreboard_docs_ref")

    @property
    def data_ref(self) -> str | None:
        """Return the machine-readable source document path."""

        return self.capability.field("universal_compatibility_scoreboard_data_ref")

    @property
    def support_status_vocabulary(self) -> tuple[str, ...]:
        """Return status tokens used by the scoreboard."""

        return _split_csv(
            self.capability.field("universal_compatibility_support_status_vocabulary")
        )

    @property
    def row_order(self) -> tuple[str, ...]:
        """Return scoreboard row IDs in stable order."""

        return _split_csv(self.capability.field("universal_compatibility_row_order"))

    @property
    def rows(self) -> tuple[UniversalCompatibilityRow, ...]:
        """Return all scoreboard rows."""

        return tuple(self.row(row_id) for row_id in self.row_order)

    @property
    def runtime_supported_count(self) -> int:
        """Return runtime-supported row count."""

        return (
            self.capability.envelope.field_int(
                "universal_compatibility_runtime_supported_count", 0
            )
            or 0
        )

    @property
    def smoke_supported_count(self) -> int:
        """Return smoke-supported row count."""

        return (
            self.capability.envelope.field_int(
                "universal_compatibility_smoke_supported_count", 0
            )
            or 0
        )

    @property
    def report_only_count(self) -> int:
        """Return report-only row count."""

        return (
            self.capability.envelope.field_int(
                "universal_compatibility_report_only_count", 0
            )
            or 0
        )

    @property
    def blocked_count(self) -> int:
        """Return blocked row count."""

        return (
            self.capability.envelope.field_int("universal_compatibility_blocked_count", 0)
            or 0
        )

    @property
    def claim_boundary(self) -> str | None:
        """Return the scoreboard-level claim boundary."""

        return self.capability.field("universal_compatibility_claim_boundary")

    @property
    def all_rows_no_fallback_no_external_engine(self) -> bool:
        """Whether every row preserves no fallback and no external engine."""

        return (
            self.capability.envelope.field_bool(
                "universal_compatibility_all_rows_fallback_attempted_false", False
            )
            is True
            and self.capability.envelope.field_bool(
                "universal_compatibility_all_rows_external_engine_invoked_false", False
            )
            is True
            and all(row.no_fallback_no_external_engine for row in self.rows)
        )

    @property
    def object_store_runtime_supported(self) -> bool:
        """Whether object-store runtime is supported by this scoreboard."""

        return (
            self.capability.envelope.field_bool(
                "universal_compatibility_object_store_runtime_supported", False
            )
            is True
        )

    @property
    def table_runtime_supported(self) -> bool:
        """Whether table/lakehouse runtime is supported by this scoreboard."""

        return (
            self.capability.envelope.field_bool(
                "universal_compatibility_table_runtime_supported", False
            )
            is True
        )

    @property
    def foundry_runtime_supported(self) -> bool:
        """Whether Foundry runtime is supported by this scoreboard."""

        return (
            self.capability.envelope.field_bool(
                "universal_compatibility_foundry_runtime_supported", False
            )
            is True
        )

    @property
    def sql_dataframe_runtime_supported(self) -> bool:
        """Whether broad SQL/DataFrame runtime is supported by this scoreboard."""

        return (
            self.capability.envelope.field_bool(
                "universal_compatibility_sql_dataframe_runtime_supported", False
            )
            is True
        )

    @property
    def source_free_generated_output_contract(
        self,
    ) -> SourceFreeGeneratedOutputCompatibilityContract:
        """Return the compatibility-level source-free generated-output contract."""

        return SourceFreeGeneratedOutputCompatibilityContract(self.capability)

    @property
    def object_store_admission_ladder(self) -> ObjectStoreAdmissionLadder:
        """Return the S3/GCS/ADLS object-store admission ladder."""

        return ObjectStoreAdmissionLadder(self.capability)

    @property
    def table_format_boundary_matrix(self) -> TableFormatBoundaryMatrix:
        """Return the Iceberg/Delta/Hudi table-format boundary matrix."""

        return TableFormatBoundaryMatrix(self.capability)

    @property
    def database_warehouse_boundary_matrix(self) -> DatabaseWarehouseBoundaryMatrix:
        """Return the database/warehouse import-export boundary matrix."""

        return DatabaseWarehouseBoundaryMatrix(self.capability)

    def row(self, surface_id: str) -> UniversalCompatibilityRow:
        """Return one scoreboard row by surface ID."""

        normalized = surface_id.strip().lower().replace("-", "_")
        if normalized not in self.row_order:
            raise KeyError(f"compatibility surface {surface_id!r} is not in the scoreboard")
        prefix = f"universal_compatibility_row_{normalized}"
        return UniversalCompatibilityRow(
            surface_id=normalized,
            surface=self.capability.field(f"{prefix}_surface"),
            surface_family=self.capability.field(f"{prefix}_surface_family"),
            direction=self.capability.field(f"{prefix}_direction"),
            support_status=self.capability.field(f"{prefix}_support_status"),
            runtime_supported=self.capability.envelope.field_bool(
                f"{prefix}_runtime_supported"
            ),
            smoke_supported=self.capability.envelope.field_bool(
                f"{prefix}_smoke_supported"
            ),
            report_only=self.capability.envelope.field_bool(f"{prefix}_report_only"),
            credential_required=self.capability.envelope.field_bool(
                f"{prefix}_credential_required"
            ),
            network_required=self.capability.envelope.field_bool(
                f"{prefix}_network_required"
            ),
            source_io_performed=self.capability.envelope.field_bool(
                f"{prefix}_source_io_performed"
            ),
            output_io_performed=self.capability.envelope.field_bool(
                f"{prefix}_output_io_performed"
            ),
            native_io_certificate_status=self.capability.field(
                f"{prefix}_native_io_certificate_status"
            ),
            generated_source_certificate_status=self.capability.field(
                f"{prefix}_generated_source_certificate_status"
            ),
            fallback_attempted=self.capability.envelope.field_bool(
                f"{prefix}_fallback_attempted"
            ),
            external_engine_invoked=self.capability.envelope.field_bool(
                f"{prefix}_external_engine_invoked"
            ),
            claim_gate_status=self.capability.field(f"{prefix}_claim_gate_status"),
            blocker_id=self.capability.field(f"{prefix}_blocker_id"),
            required_future_evidence=_split_csv(
                self.capability.field(f"{prefix}_required_future_evidence")
            ),
            claim_boundary=self.capability.field(f"{prefix}_claim_boundary"),
        )


@dataclass(frozen=True, slots=True)
class WrapperConnectorRegistryRow:
    """One wrapper/connector implementation registry row."""

    row_id: str
    family: str | None
    planned_package: str | None
    maturity: str | None
    primary_transport: str | None
    support_status: str | None
    user_visible_surface: str | None
    implementation_evidence: tuple[str, ...]
    deterministic_diagnostic_code: str | None
    required_evidence: tuple[str, ...]
    explicit_execution_available: bool | None
    dependency_added: bool | None
    network_listener_started: bool | None
    data_plane_bridge_supported: bool | None
    external_engine_invoked: bool | None
    fallback_attempted: bool | None
    claim_gate_status: str | None
    claim_boundary: str | None

    @property
    def ready_local(self) -> bool:
        """Whether this wrapper surface is ready for scoped local use."""

        return self.support_status == "ready_local"

    @property
    def blocked(self) -> bool:
        """Whether this wrapper/connector remains blocked."""

        return self.support_status == "blocked"

    @property
    def no_dependency_network_or_fallback(self) -> bool:
        """Whether the row remains dependency-free, listener-free, and fallback-free."""

        return (
            self.dependency_added is False
            and self.network_listener_started is False
            and self.external_engine_invoked is False
            and self.fallback_attempted is False
        )


@dataclass(frozen=True, slots=True)
class WrapperConnectorRegistry:
    """Typed view over the wrapper/connector implementation registry."""

    capability: "CapabilityView"

    @property
    def schema_version(self) -> str | None:
        """Return the registry schema version."""

        return self.capability.field("wrapper_connector_registry_schema_version")

    @property
    def report_id(self) -> str | None:
        """Return the registry report identifier."""

        return self.capability.field("wrapper_connector_registry_report_id")

    @property
    def docs_ref(self) -> str | None:
        """Return the registry reference document path."""

        return self.capability.field("wrapper_connector_registry_docs_ref")

    @property
    def support_status_vocabulary(self) -> tuple[str, ...]:
        """Return the support status vocabulary."""

        return _split_csv(
            self.capability.field("wrapper_connector_registry_support_status_vocabulary")
        )

    @property
    def row_order(self) -> tuple[str, ...]:
        """Return registry rows in stable order."""

        return _split_csv(self.capability.field("wrapper_connector_registry_row_order"))

    @property
    def rows(self) -> tuple[WrapperConnectorRegistryRow, ...]:
        """Return all wrapper/connector registry rows."""

        return tuple(self.row(row_id) for row_id in self.row_order)

    @property
    def ready_local_count(self) -> int:
        """Return the number of scoped local ready rows."""

        return (
            self.capability.envelope.field_int(
                "wrapper_connector_registry_ready_local_count", 0
            )
            or 0
        )

    @property
    def report_only_count(self) -> int:
        """Return the number of report-only rows."""

        return (
            self.capability.envelope.field_int(
                "wrapper_connector_registry_report_only_count", 0
            )
            or 0
        )

    @property
    def blocked_count(self) -> int:
        """Return the number of blocked rows."""

        return (
            self.capability.envelope.field_int(
                "wrapper_connector_registry_blocked_count", 0
            )
            or 0
        )

    @property
    def diagnostic_codes(self) -> tuple[str, ...]:
        """Return deterministic diagnostic codes for unavailable wrappers/connectors."""

        return _split_csv(self.capability.field("wrapper_connector_registry_diagnostic_codes"))

    @property
    def claim_gate_status(self) -> str | None:
        """Return the registry claim gate status."""

        return self.capability.field("wrapper_connector_registry_claim_gate_status")

    @property
    def wrapper_ecosystem_claim_allowed(self) -> bool:
        """Whether a broad wrapper ecosystem claim is allowed."""

        return (
            self.capability.envelope.field_bool(
                "wrapper_connector_registry_wrapper_ecosystem_claim_allowed",
                False,
            )
            is True
        )

    @property
    def all_rows_no_fallback_no_external_engine(self) -> bool:
        """Whether all rows preserve no-fallback/no-external-engine posture."""

        return (
            self.capability.envelope.field_bool(
                "wrapper_connector_registry_all_rows_no_fallback_no_external_engine",
                False,
            )
            is True
            and all(row.no_dependency_network_or_fallback for row in self.rows)
        )

    def row(self, row_id: str) -> WrapperConnectorRegistryRow:
        """Return one wrapper/connector registry row."""

        normalized = row_id.strip().lower().replace("-", "_")
        if normalized not in self.row_order:
            raise KeyError(f"wrapper/connector registry row {row_id!r} is not present")
        prefix = f"wrapper_connector_registry_row_{normalized}"
        return WrapperConnectorRegistryRow(
            row_id=normalized,
            family=self.capability.field(f"{prefix}_family"),
            planned_package=self.capability.field(f"{prefix}_planned_package"),
            maturity=self.capability.field(f"{prefix}_maturity"),
            primary_transport=self.capability.field(f"{prefix}_primary_transport"),
            support_status=self.capability.field(f"{prefix}_support_status"),
            user_visible_surface=self.capability.field(f"{prefix}_user_visible_surface"),
            implementation_evidence=_split_csv(
                self.capability.field(f"{prefix}_implementation_evidence")
            ),
            deterministic_diagnostic_code=self.capability.field(
                f"{prefix}_deterministic_diagnostic_code"
            ),
            required_evidence=_split_csv(self.capability.field(f"{prefix}_required_evidence")),
            explicit_execution_available=self.capability.envelope.field_bool(
                f"{prefix}_explicit_execution_available"
            ),
            dependency_added=self.capability.envelope.field_bool(f"{prefix}_dependency_added"),
            network_listener_started=self.capability.envelope.field_bool(
                f"{prefix}_network_listener_started"
            ),
            data_plane_bridge_supported=self.capability.envelope.field_bool(
                f"{prefix}_data_plane_bridge_supported"
            ),
            external_engine_invoked=self.capability.envelope.field_bool(
                f"{prefix}_external_engine_invoked"
            ),
            fallback_attempted=self.capability.envelope.field_bool(
                f"{prefix}_fallback_attempted"
            ),
            claim_gate_status=self.capability.field(f"{prefix}_claim_gate_status"),
            claim_boundary=self.capability.field(f"{prefix}_claim_boundary"),
        )


@dataclass(frozen=True, slots=True)
class DataFrameNotebookPackageReadinessRow:
    """One DataFrame/notebook/package readiness row."""

    row_id: str
    family: str | None
    surface: str | None
    support_status: str | None
    local_install_smoke: bool | None
    package_publication_allowed: bool | None
    dataframe_runtime_supported: bool | None
    notebook_runtime_supported: bool | None
    deterministic_diagnostic_code: str | None
    blocker_id: str | None
    required_evidence: tuple[str, ...]
    claim_gate_status: str | None
    fallback_attempted: bool | None
    external_engine_invoked: bool | None
    claim_boundary: str | None

    @property
    def ready_local(self) -> bool:
        """Whether this readiness row has local non-runtime readiness evidence."""

        return self.support_status == "ready_local"

    @property
    def smoke_supported(self) -> bool:
        """Whether this readiness row is supported only as a scoped smoke proof."""

        return self.support_status == "smoke_supported"

    @property
    def report_only(self) -> bool:
        """Whether this readiness row is report-only posture."""

        return self.support_status == "report_only"

    @property
    def blocked(self) -> bool:
        """Whether this readiness row remains blocked."""

        return self.support_status == "blocked"

    @property
    def no_fallback_no_external_engine(self) -> bool:
        """Whether the row preserves no fallback and no external engine invocation."""

        return self.fallback_attempted is False and self.external_engine_invoked is False

    @property
    def no_runtime_claims(self) -> bool:
        """Whether this row avoids publication/DataFrame/notebook runtime claims."""

        return (
            self.package_publication_allowed is False
            and self.dataframe_runtime_supported is False
            and self.notebook_runtime_supported is False
        )


@dataclass(frozen=True, slots=True)
class DataFrameNotebookPackageReadinessReport:
    """Typed view over GAR-0010-B DataFrame/notebook/package readiness posture."""

    capability: "CapabilityView"

    @property
    def schema_version(self) -> str | None:
        """Return the readiness report schema version."""

        return self.capability.field("dataframe_notebook_package_readiness_schema_version")

    @property
    def report_id(self) -> str | None:
        """Return the readiness report identifier."""

        return self.capability.field("dataframe_notebook_package_readiness_report_id")

    @property
    def docs_ref(self) -> str | None:
        """Return the readiness report reference document."""

        return self.capability.field("dataframe_notebook_package_readiness_docs_ref")

    @property
    def source_refs(self) -> tuple[str, ...]:
        """Return governing source references for this readiness report."""

        return _split_csv(
            self.capability.field("dataframe_notebook_package_readiness_source_refs")
        )

    @property
    def support_status_vocabulary(self) -> tuple[str, ...]:
        """Return status values used by this readiness report."""

        return _split_csv(
            self.capability.field(
                "dataframe_notebook_package_readiness_support_status_vocabulary"
            )
        )

    @property
    def row_order(self) -> tuple[str, ...]:
        """Return readiness rows in stable report order."""

        return _split_csv(
            self.capability.field("dataframe_notebook_package_readiness_row_order")
        )

    @property
    def rows(self) -> tuple[DataFrameNotebookPackageReadinessRow, ...]:
        """Return all readiness rows."""

        return tuple(self.row(row_id) for row_id in self.row_order)

    @property
    def ready_local_count(self) -> int:
        """Return rows with local non-runtime readiness evidence."""

        return (
            self.capability.envelope.field_int(
                "dataframe_notebook_package_readiness_ready_local_count", 0
            )
            or 0
        )

    @property
    def smoke_supported_count(self) -> int:
        """Return rows with scoped smoke support."""

        return (
            self.capability.envelope.field_int(
                "dataframe_notebook_package_readiness_smoke_supported_count", 0
            )
            or 0
        )

    @property
    def report_only_count(self) -> int:
        """Return report-only rows."""

        return (
            self.capability.envelope.field_int(
                "dataframe_notebook_package_readiness_report_only_count", 0
            )
            or 0
        )

    @property
    def blocked_count(self) -> int:
        """Return blocked rows."""

        return (
            self.capability.envelope.field_int(
                "dataframe_notebook_package_readiness_blocked_count", 0
            )
            or 0
        )

    @property
    def local_install_smoke_supported(self) -> bool:
        """Whether local install/source-tree smoke is available."""

        return (
            self.capability.envelope.field_bool(
                "dataframe_notebook_package_readiness_local_install_smoke_supported",
                False,
            )
            is True
        )

    @property
    def installed_package_smoke_distinct_from_runtime_support(self) -> bool:
        """Whether the report separates package smoke from runtime support."""

        return (
            self.capability.envelope.field_bool(
                "dataframe_notebook_package_readiness_installed_package_smoke_distinct_from_runtime_support",
                False,
            )
            is True
        )

    @property
    def dataframe_runtime_supported(self) -> bool:
        """Whether broad DataFrame runtime is supported."""

        return (
            self.capability.envelope.field_bool(
                "dataframe_notebook_package_readiness_dataframe_runtime_supported",
                False,
            )
            is True
        )

    @property
    def notebook_runtime_supported(self) -> bool:
        """Whether notebook runtime/rich display is supported."""

        return (
            self.capability.envelope.field_bool(
                "dataframe_notebook_package_readiness_notebook_runtime_supported",
                False,
            )
            is True
        )

    @property
    def package_publication_ready(self) -> bool:
        """Whether public package publication gates are ready."""

        return (
            self.capability.envelope.field_bool(
                "dataframe_notebook_package_readiness_package_publication_ready",
                False,
            )
            is True
        )

    @property
    def package_publication_claim_allowed(self) -> bool:
        """Whether a public package publication claim is allowed."""

        return (
            self.capability.envelope.field_bool(
                "dataframe_notebook_package_readiness_package_publication_claim_allowed",
                False,
            )
            is True
        )

    @property
    def dataframe_runtime_claim_allowed(self) -> bool:
        """Whether a broad DataFrame runtime claim is allowed."""

        return (
            self.capability.envelope.field_bool(
                "dataframe_notebook_package_readiness_dataframe_runtime_claim_allowed",
                False,
            )
            is True
        )

    @property
    def notebook_runtime_claim_allowed(self) -> bool:
        """Whether a notebook runtime claim is allowed."""

        return (
            self.capability.envelope.field_bool(
                "dataframe_notebook_package_readiness_notebook_runtime_claim_allowed",
                False,
            )
            is True
        )

    @property
    def claim_gate_status(self) -> str | None:
        """Return the readiness report claim gate status."""

        return self.capability.field("dataframe_notebook_package_readiness_claim_gate_status")

    @property
    def claim_boundary(self) -> str | None:
        """Return the readiness report claim boundary."""

        return self.capability.field("dataframe_notebook_package_readiness_claim_boundary")

    @property
    def all_rows_no_fallback_no_external_engine(self) -> bool:
        """Whether every row preserves no fallback and no external engine invocation."""

        return (
            self.capability.envelope.field_bool(
                "dataframe_notebook_package_readiness_fallback_attempted", True
            )
            is False
            and self.capability.envelope.field_bool(
                "dataframe_notebook_package_readiness_external_engine_invoked", True
            )
            is False
            and all(row.no_fallback_no_external_engine for row in self.rows)
        )

    @property
    def all_rows_no_runtime_claims(self) -> bool:
        """Whether every row avoids runtime/publication claim expansion."""

        return (
            self.capability.envelope.field_bool(
                "dataframe_notebook_package_readiness_all_rows_no_runtime_claims",
                False,
            )
            is True
            and all(row.no_runtime_claims for row in self.rows)
        )

    def row(self, row_id: str) -> DataFrameNotebookPackageReadinessRow:
        """Return one readiness row by ID."""

        normalized = row_id.strip().lower().replace("-", "_")
        if normalized not in self.row_order:
            raise KeyError(
                f"DataFrame/notebook/package readiness row {row_id!r} is not present"
            )
        prefix = f"dataframe_notebook_package_readiness_row_{normalized}"
        return DataFrameNotebookPackageReadinessRow(
            row_id=normalized,
            family=self.capability.field(f"{prefix}_family"),
            surface=self.capability.field(f"{prefix}_surface"),
            support_status=self.capability.field(f"{prefix}_support_status"),
            local_install_smoke=self.capability.envelope.field_bool(
                f"{prefix}_local_install_smoke"
            ),
            package_publication_allowed=self.capability.envelope.field_bool(
                f"{prefix}_package_publication_allowed"
            ),
            dataframe_runtime_supported=self.capability.envelope.field_bool(
                f"{prefix}_dataframe_runtime_supported"
            ),
            notebook_runtime_supported=self.capability.envelope.field_bool(
                f"{prefix}_notebook_runtime_supported"
            ),
            deterministic_diagnostic_code=self.capability.field(
                f"{prefix}_deterministic_diagnostic_code"
            ),
            blocker_id=self.capability.field(f"{prefix}_blocker_id"),
            required_evidence=_split_csv(self.capability.field(f"{prefix}_required_evidence")),
            claim_gate_status=self.capability.field(f"{prefix}_claim_gate_status"),
            fallback_attempted=self.capability.envelope.field_bool(
                f"{prefix}_fallback_attempted"
            ),
            external_engine_invoked=self.capability.envelope.field_bool(
                f"{prefix}_external_engine_invoked"
            ),
            claim_boundary=self.capability.field(f"{prefix}_claim_boundary"),
        )


@dataclass(frozen=True, slots=True)
class CapabilityView:
    """Typed convenience view over one capability-discovery envelope."""

    scope: str
    envelope: OutputEnvelope

    @property
    def status(self) -> str:
        """Return the capability envelope status."""

        return self.envelope.status

    @property
    def fields(self) -> Mapping[str, str]:
        """Return capability fields as a mapping."""

        return self.envelope.field_map

    @property
    def _fields_without_source_free_admission_metadata(self) -> Mapping[str, str]:
        """Return fields excluding static source-free admission row effect metadata."""

        excluded_prefixes = (
            "generated_source_api_admission_",
            "generated_source_evidence_alignment_",
            "python_ctx_",
            "python_generated_source_",
            "sql_literal_",
            "sql_values",
            "sql_source_free_",
            "sql_generate_series_",
            "dataframe_source_free_",
            "dataframe_generated_",
        )
        return {
            key: value
            for key, value in self.fields.items()
            if not key.startswith(excluded_prefixes)
        }

    @property
    def diagnostics(self) -> tuple[Diagnostic, ...]:
        """Return capability diagnostics."""

        return self.envelope.diagnostics

    @property
    def fallback_attempted(self) -> bool:
        """Whether this capability command attempted fallback execution."""

        return (
            self.envelope.fallback.attempted
            or _any_field_bool(
                self.fields,
                exact=("fallback_attempted",),
                suffixes=("_fallback_attempted",),
            )
        )

    @property
    def fallback_allowed(self) -> bool:
        """Whether this capability view allows fallback execution."""

        return (
            self.envelope.fallback.allowed
            or _any_field_bool(
                self.fields,
                exact=("fallback_allowed", "fallback_execution_allowed"),
                suffixes=("_fallback_allowed", "_fallback_execution_allowed"),
            )
        )

    @property
    def blocker_ids(self) -> tuple[str, ...]:
        """Return stable blocker IDs surfaced by this capability view."""

        values: list[str] = []
        for key, value in self.fields.items():
            if key == "blocker_id" or key.endswith("_blocker_id"):
                values.append(value)
            elif key == "blocker_ids" or key.endswith("_blocker_ids"):
                values.extend(_split_csv(value))
        return tuple(dict.fromkeys(part for part in values if part))

    @property
    def severity(self) -> str | None:
        """Return the top-level unsupported/blocked severity when present."""

        return self.envelope.field("severity")

    @property
    def required_evidence(self) -> tuple[str, ...]:
        """Return required evidence surfaces named by the capability view."""

        values: list[str] = []
        for key, value in self.fields.items():
            if key == "required_evidence" or key.endswith("_required_evidence"):
                values.extend(_split_csv(value))
        return tuple(dict.fromkeys(part for part in values if part))

    @property
    def suggested_next_action(self) -> str | None:
        """Return the top-level suggested next action when present."""

        return self.envelope.field("suggested_next_action")

    @property
    def no_runtime(self) -> bool:
        """Whether this view declares no runtime execution."""

        return self.envelope.field_bool("no_runtime", False) is True

    @property
    def no_fallback(self) -> bool:
        """Whether this view declares no fallback execution."""

        return self.envelope.field_bool("no_fallback", False) is True

    @property
    def no_effects(self) -> bool:
        """Whether this view declares no external effects."""

        return self.envelope.field_bool("no_effects", False) is True or not any(
            (
                self.data_read,
                self.write_io,
                self.object_store_io,
                self.catalog_io,
                self.external_engine_invoked,
            )
        )

    @property
    def support_status(self) -> str | None:
        """Return the explicit support/capability status when present."""

        return _first_field_value(
            self.fields,
            exact=(
                "support_status",
                "capability_status",
                "certification_status",
                "status",
                "maturity",
            ),
            suffixes=(
                "_support_status",
                "_capability_status",
                "_certification_status",
            ),
        )

    @property
    def claim_gate_statuses(self) -> tuple[str, ...]:
        """Return claim-gate statuses exposed by this capability view."""

        values = _field_values(
            self.fields,
            exact=("claim_gate_status", "planner_readiness_claim_gate_status"),
            suffixes=("_claim_gate_status",),
        )
        return tuple(dict.fromkeys(value for value in values if value))

    @property
    def claim_gate_status(self) -> str | None:
        """Return the first explicit claim-gate status when present."""

        return _first_field_value(
            self.fields,
            exact=("claim_gate_status", "planner_readiness_claim_gate_status"),
            suffixes=("_claim_gate_status",),
        )

    @property
    def runtime_execution(self) -> bool:
        """Whether this capability view reports runtime execution."""

        return _any_field_bool(
            self._fields_without_source_free_admission_metadata,
            exact=(
                "runtime_execution",
                "runtime_execution_performed",
                "query_execution",
                "local_execution_performed",
            ),
            suffixes=(
                "_runtime_execution",
                "_runtime_execution_performed",
                "_query_execution",
                "_local_execution_performed",
            ),
        )

    @property
    def data_read(self) -> bool:
        """Whether this capability view reports data-read I/O."""

        return _any_field_bool(
            self._fields_without_source_free_admission_metadata,
            exact=("data_read", "read_io"),
            suffixes=("_data_read", "_read_io"),
        )

    @property
    def write_io(self) -> bool:
        """Whether this capability view reports write I/O."""

        return _any_field_bool(
            self._fields_without_source_free_admission_metadata,
            exact=("write_io", "manifest_write_io"),
            suffixes=("_write_io", "_manifest_write_io"),
        )

    @property
    def object_store_io(self) -> bool:
        """Whether this capability view reports object-store I/O."""

        return _any_field_bool(
            self.fields,
            exact=("object_store_io", "object_store_read_io", "object_store_write_io"),
            suffixes=(
                "_object_store_io",
                "_object_store_read_io",
                "_object_store_write_io",
            ),
        )

    @property
    def catalog_io(self) -> bool:
        """Whether this capability view reports catalog I/O."""

        return _any_field_bool(
            self.fields,
            exact=("catalog_io", "catalog_probe", "catalog_read_io", "catalog_write_io"),
            suffixes=(
                "_catalog_io",
                "_catalog_probe",
                "_catalog_read_io",
                "_catalog_write_io",
            ),
        )

    @property
    def external_engine_invoked(self) -> bool:
        """Whether this capability view reports external-engine invocation."""

        return _any_field_bool(
            self.fields,
            exact=("external_engine_invoked", "external_engine_execution"),
            suffixes=("_external_engine_invoked", "_external_engine_execution"),
        )

    @property
    def capability_state(self) -> str | None:
        """Return the best available support or certification state field."""

        return self.support_status

    @property
    def required_gates(self) -> tuple[str, ...]:
        """Return required/blocking gate field names that are explicitly true."""

        gates: list[str] = []
        for key, value in self.fields.items():
            normalized = value.strip().lower()
            if normalized != "true":
                continue
            if (
                key.endswith("_required")
                or key.endswith("_required_before_claim")
                or key.endswith("_blocked")
                or "required_gate" in key
            ):
                gates.append(key)
        return tuple(gates)

    @property
    def materialization_boundaries(self) -> tuple[str, ...]:
        """Return materialization-related field names emitted by the capability surface."""

        return tuple(
            key
            for key, value in self.fields.items()
            if "materialization" in key and value not in {"", "false", "none"}
        )

    @property
    def planner_readiness_rows(self) -> tuple[str, ...]:
        """Return SQL/DataFrame planner-readiness row IDs when exposed."""

        return _split_csv(self.envelope.field("planner_readiness_row_order"))

    @property
    def sql_planner_readiness_rows(self) -> tuple[str, ...]:
        """Return SQL planner-readiness row IDs when exposed."""

        return _split_csv(self.envelope.field("planner_readiness_sql_row_order"))

    @property
    def dataframe_planner_readiness_rows(self) -> tuple[str, ...]:
        """Return DataFrame planner-readiness row IDs when exposed."""

        return _split_csv(self.envelope.field("planner_readiness_dataframe_row_order"))

    @property
    def dataframe_method_matrix(self) -> DataFrameMethodCapabilityMatrix:
        """Return the report-only Python DataFrame method capability matrix."""

        return DataFrameMethodCapabilityMatrix.from_capability(self)

    @property
    def dataframe_future_contract_matrix(
        self,
    ) -> DataFrameFutureContractClassificationMatrix:
        """Return classified future-contract variants for admitted DataFrame methods."""

        from ._dataframe_catalog import DATAFRAME_FUTURE_CONTRACT_CLASSIFICATION_MATRIX

        return DATAFRAME_FUTURE_CONTRACT_CLASSIFICATION_MATRIX

    @property
    def etl_workflow_matrix(self) -> ETLWorkflowCapabilityMatrix:
        """Return the report-only ETL workflow capability matrix."""

        return ETLWorkflowCapabilityMatrix.from_capability(self)

    @property
    def generated_source_contract(self) -> GeneratedSourceCertificateContract:
        """Return source-free generated-output contract posture exposed by this capability."""

        return GeneratedSourceCertificateContract(self)

    @property
    def generated_source_api_admission(self) -> GeneratedSourceApiAdmissionMatrix:
        """Return source-free SQL/DataFrame/Python/API admission posture."""

        return GeneratedSourceApiAdmissionMatrix(self)

    @property
    def generated_source_evidence_alignment(self) -> GeneratedSourceEvidenceAlignmentReport:
        """Return GAR-NOVEL-1A generated-source evidence/export alignment posture."""

        return GeneratedSourceEvidenceAlignmentReport(self)

    @property
    def openlineage_facet_mapping(self) -> OpenLineageFacetMappingReport:
        """Return GAR-NOVEL-1B OpenLineage facet mapping posture."""

        return OpenLineageFacetMappingReport(self)

    @property
    def opentelemetry_trace_export_contract(self) -> OpenTelemetryTraceExportContractReport:
        """Return GAR-NOVEL-1C OpenTelemetry trace-export contract posture."""

        return OpenTelemetryTraceExportContractReport(self)

    @property
    def universal_compatibility_scoreboard(self) -> UniversalCompatibilityScoreboard:
        """Return universal source/sink compatibility coverage posture."""

        return UniversalCompatibilityScoreboard(self)

    @property
    def wrapper_connector_registry(self) -> WrapperConnectorRegistry:
        """Return wrapper and connector implementation status posture."""

        return WrapperConnectorRegistry(self)

    @property
    def dataframe_notebook_package_readiness(
        self,
    ) -> DataFrameNotebookPackageReadinessReport:
        """Return DataFrame/notebook/package surface readiness posture."""

        return DataFrameNotebookPackageReadinessReport(self)

    @property
    def planner_readiness_claim_gate_status(self) -> str | None:
        """Return the planner-readiness claim gate status when present."""

        return self.envelope.field("planner_readiness_claim_gate_status")

    @property
    def planner_readiness_non_executing(self) -> bool:
        """Whether planner readiness reports avoided parser, planner, runtime, and fallback work."""

        keys = (
            "planner_readiness_parser_executed",
            "planner_readiness_binder_executed",
            "planner_readiness_planner_executed",
            "planner_readiness_runtime_execution",
            "planner_readiness_dataframe_runtime",
            "planner_readiness_external_engine_invoked",
            "planner_readiness_fallback_attempted",
        )
        if not any(self.envelope.field(key) is not None for key in keys):
            return False
        return all(
            self.envelope.field_bool(key, False) is False
            for key in keys
        )

    @property
    def posture(self) -> CapabilityPosture:
        """Return a normalized no-scraping capability posture."""

        support_status = self.support_status
        support_token = _status_token(support_status)
        claim_gate_status = self.claim_gate_status
        unsupported = (
            self.status in {"error", "unsupported", "blocked"}
            or "unsupported" in support_token
            or "blocked" in support_token
            or (
                self.severity in {"error", "fatal"}
                and (self.blocker_ids or self.no_runtime)
            )
        )
        supported = (
            not unsupported
            and (
                support_token.startswith("supported")
                or support_token.startswith("runtime_supported")
                or support_token.startswith("supported_with_")
                or support_token in {
                    "fixture_certified",
                    "fixture_smoke_only",
                    "scoped_local_smoke_only",
                }
            )
        )
        report_only = (
            not supported
            and (
                "report_only" in support_token
                or support_token in {"planned", "declared", "not_implemented", ""}
                or unsupported
            )
        )
        claim_token = _status_token(claim_gate_status)
        claim_grade = claim_token in {"claim_grade", "claim_grade_allowed"}
        return CapabilityPosture(
            scope=self.scope,
            command_status=self.status,
            support_status=support_status,
            claim_gate_status=claim_gate_status,
            claim_gate_statuses=self.claim_gate_statuses,
            severity=self.severity,
            supported=supported,
            report_only=report_only,
            unsupported=unsupported,
            claim_grade=claim_grade,
            no_runtime=self.no_runtime,
            runtime_execution=self.runtime_execution,
            data_read=self.data_read,
            write_io=self.write_io,
            object_store_io=self.object_store_io,
            catalog_io=self.catalog_io,
            no_effects=self.no_effects,
            fallback_attempted=self.fallback_attempted,
            fallback_allowed=self.fallback_allowed,
            no_fallback=self.no_fallback,
            external_engine_invoked=self.external_engine_invoked,
            blocker_ids=self.blocker_ids,
            required_evidence=self.required_evidence,
            required_gates=self.required_gates,
            materialization_boundaries=self.materialization_boundaries,
            suggested_next_action=self.suggested_next_action,
        )

    def field(self, key: str, default: str | None = None) -> str | None:
        """Return a capability field value."""

        return self.envelope.field(key, default)


@dataclass(frozen=True, slots=True)
class ContextCapabilities:
    """Aggregated side-effect-free capability discovery results."""

    status: OutputEnvelope
    views: Mapping[str, CapabilityView]
    input_adapters: OutputEnvelope | None = None

    @property
    def fallback_attempted(self) -> bool:
        """Whether any capability/discovery command attempted fallback execution."""

        adapter_fallback = (
            self.input_adapters.fallback.attempted
            if self.input_adapters is not None
            else False
        )
        return (
            self.status.fallback.attempted
            or adapter_fallback
            or any(view.fallback_attempted for view in self.views.values())
        )

    @property
    def python(self) -> CapabilityView:
        """Return Python wrapper capability state."""

        return self.scope("python")

    @property
    def deployment(self) -> CapabilityView:
        """Return packaging/deployment capability state."""

        return self.scope("deployment")

    @property
    def adapters(self) -> CapabilityView:
        """Return adapter capability state."""

        return self.scope("adapters")

    @property
    def functions(self) -> CapabilityView:
        """Return function capability state."""

        return self.scope("functions")

    @property
    def operators(self) -> CapabilityView:
        """Return operator capability state."""

        return self.scope("operators")

    @property
    def sql_support(self) -> CapabilityView:
        """Return SQL capability state."""

        return self.scope("sql")

    @property
    def certification(self) -> CapabilityView:
        """Return certification capability state."""

        return self.scope("certification")

    @property
    def engines(self) -> CapabilityView:
        """Return CG-22 engine-mode capability state."""

        return self.scope("engines")

    @property
    def workflow(self) -> CapabilityView:
        """Return CG-21 workflow capability parity state."""

        return self.scope("workflow")

    @property
    def data_etl(self) -> CapabilityView:
        """Return data/ETL surface capability state."""

        return self.scope("data-etl")

    @property
    def dataframe(self) -> CapabilityView:
        """Return DataFrame/query-builder capability state."""

        return self.scope("dataframe")

    @property
    def compatibility(self) -> CapabilityView:
        """Return universal compatibility scoreboard capability state."""

        return self.scope("compatibility")

    @property
    def dataframe_method_matrix(self) -> DataFrameMethodCapabilityMatrix:
        """Return DataFrame/query-builder method support and claim boundaries."""

        return self.dataframe.dataframe_method_matrix

    @property
    def dataframe_future_contract_matrix(
        self,
    ) -> DataFrameFutureContractClassificationMatrix:
        """Return classified future-contract variants for admitted DataFrame methods."""

        return self.dataframe.dataframe_future_contract_matrix

    @property
    def user_route_capability_report(self) -> UserRouteCapabilityReport:
        """Return user/agent route-selection and Vortex-normalization posture."""

        from ._workflow_catalog import USER_ROUTE_CAPABILITY_ROWS

        return UserRouteCapabilityReport(rows=USER_ROUTE_CAPABILITY_ROWS)

    @property
    def local_vortex_primitive_route_report(self) -> LocalVortexPrimitiveRouteReport:
        """Return operation-level local Vortex primitive route coverage."""

        from ._workflow_catalog import LOCAL_VORTEX_PRIMITIVE_ROUTE_ROWS

        return LocalVortexPrimitiveRouteReport(rows=LOCAL_VORTEX_PRIMITIVE_ROUTE_ROWS)


    @property
    def source_prepared_state_scope_report(self) -> SourcePreparedStateScopeReport:
        """Return v1 SourceState and prepared-state reuse scope posture."""

        return SourcePreparedStateScopeReport(
            user_routes=self.user_route_capability_report,
        )

    @property
    def local_output_sink_scope_report(self) -> LocalOutputSinkScopeReport:
        """Return v1 local output and sink scope posture."""

        from ._dataframe_catalog import DATAFRAME_METHOD_CAPABILITY_ROWS

        return LocalOutputSinkScopeReport(
            dataframe_methods=DATAFRAME_METHOD_CAPABILITY_ROWS,
            user_routes=self.user_route_capability_report,
        )

    @property
    def dataframe_notebook_package_readiness(
        self,
    ) -> DataFrameNotebookPackageReadinessReport:
        """Return DataFrame/notebook/package readiness and claim boundaries."""

        return self.dataframe.dataframe_notebook_package_readiness

    @property
    def etl_workflow_matrix(self) -> ETLWorkflowCapabilityMatrix:
        """Return ETL workflow support, blockers, and claim boundaries."""

        return self.workflow.etl_workflow_matrix

    @property
    def universal_compatibility_scoreboard(self) -> UniversalCompatibilityScoreboard:
        """Return universal source/sink compatibility coverage posture."""

        return self.compatibility.universal_compatibility_scoreboard

    @property
    def api_surfaces(self) -> CapabilityView:
        """Return API-surface capability state."""

        return self.scope("api-surfaces")

    @property
    def wrapper_connector_registry(self) -> WrapperConnectorRegistry:
        """Return wrapper/connector implementation status posture."""

        return self.api_surfaces.wrapper_connector_registry

    @property
    def observability(self) -> CapabilityView:
        """Return observability/lineage capability state."""

        return self.scope("observability")

    @property
    def remote_api(self) -> CapabilityView:
        """Return CG-23 remote/API capability parity state."""

        return self.scope("remote-api")

    @property
    def cross_cg(self) -> CapabilityView:
        """Return CG-21/CG-22/CG-23 parity state."""

        return self.scope("cross-cg")

    def scope(self, name: str) -> CapabilityView:
        """Return a capability view by scope name."""

        key = _normalize_scope_name(name)
        try:
            return self.views[key]
        except KeyError as exc:
            raise KeyError(f"capability scope {name!r} was not collected") from exc


class ShardLoomContext:
    """High-level Python context for side-effect-free discovery and explicit work.

    Constructing a context does not run the ShardLoom CLI, inspect datasets, probe
    catalogs, touch object stores, or invoke external engines. It selects its
    installation backend once and shares that owner's sources, plans and results.
    """

    def __init__(
        self,
        client: ShardLoomClient | None = None,
        *,
        engine: str = "auto",
        transport: str | None = None,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        resource_limits: ExecutionResourceLimits | None = None,
        float_policy: str | None = None,
        recursion_limit: int | None = None,
    ) -> None:
        from ._native_backend import normalize_float_policy, normalize_recursion_limit
        selected_float_policy = normalize_float_policy(
            getattr(client, "float_policy", "strict") if float_policy is None else float_policy
        )
        if client is not None and getattr(client, "float_policy", "strict") != selected_float_policy:
            raise ValueError("context float_policy must match the supplied client's immutable policy")
        selected_recursion_limit = normalize_recursion_limit(
            getattr(client, "recursion_limit", 1000) if recursion_limit is None else recursion_limit
        )
        if client is not None and getattr(client, "recursion_limit", 1000) != selected_recursion_limit:
            raise ValueError("context recursion_limit must match the supplied client's immutable policy")
        limits = merge_resource_limits(resource_limits, getattr(client, "resource_limits", None))
        self._resources = optional_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=getattr(client, "resources", None),
            limits=limits, origin="context",
        )
        self._resource_limits = merge_resource_limits(
            limits, self._resources.limits if self._resources is not None else None,
        )
        if client is not None and transport is not None:
            raise ValueError("client cannot be combined with transport configuration")
        from ._native_backend import application_transport
        self.client = client if client is not None else ShardLoomClient.from_env(
            transport=application_transport(transport),
            float_policy=selected_float_policy,
            recursion_limit=selected_recursion_limit,
        )
        self.engine = _normalize_engine_mode(engine)
        self._preparation_session: ShardLoomSession | None = None
        from ._connected import Catalog
        self.catalog = Catalog(self.client)
        from ._batch_function import BatchFunctionRegistry
        self.batch_functions = BatchFunctionRegistry(self.client)

    @property
    def resources(self) -> ExecutionResources | None:
        """Return the allocation inherited by work created from this context."""

        return self._resources

    @property
    def resource_limits(self) -> ExecutionResourceLimits | None:
        """Return the ceilings inherited by work, with or without a job grant."""

        return self._resource_limits

    @property
    def float_policy(self) -> str:
        """Return the immutable floating semantics policy inherited from its client."""

        return getattr(self.client, "float_policy", "strict")

    @property
    def recursion_limit(self) -> int:
        """Return the immutable recursive-term evaluation bound inherited from the client."""
        return getattr(self.client, "recursion_limit", 1000)

    @property
    def transport(self) -> str:
        """Return the transport used by this context's client."""

        return self.client.transport

    @property
    def closed(self) -> bool:
        """Whether this context's shared execution owner rejects future work."""
        return self.client.closed

    def cancel(self) -> None:
        """Cancel current work through the selected backend; completed results live on."""
        self.client.cancel()

    def close(self) -> None:
        """Revoke new work and close shared session state, preserving completed data."""
        self.catalog.clear()
        self.batch_functions.clear()
        if self._preparation_session is not None:
            self._preparation_session.close()
        else:
            self.client.close()

    def __enter__(self) -> "ShardLoomContext":
        self.client._ensure_open()
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    @classmethod
    def from_env(
        cls,
        env: Mapping[str, str] | None = None,
        *,
        engine: str = "auto",
        profile_order: Sequence[str] | None = None,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        resource_limits: ExecutionResourceLimits | None = None,
        float_policy: str | None = None,
        recursion_limit: int | None = None,
        **kwargs: object,
    ) -> "ShardLoomContext":
        """Create a context from environment configuration without running commands."""

        from ._native_backend import application_transport
        kwargs["transport"] = application_transport(
            kwargs.get("transport"), binary=kwargs.get("binary"), env=env,
        )
        if float_policy is not None:
            kwargs["float_policy"] = float_policy
        if recursion_limit is not None:
            kwargs["recursion_limit"] = recursion_limit
        return cls(
            ShardLoomClient.from_env(
                env=env,
                profile_order=profile_order,
                **kwargs,
            ),
            engine=engine,
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, resource_limits=resource_limits,
            float_policy=float_policy,
            recursion_limit=recursion_limit,
        )

    @classmethod
    def from_repo(
        cls,
        repo_root: str | os.PathLike[str] | None = None,
        *,
        engine: str = "auto",
        profile_order: Sequence[str] = DEFAULT_PROFILE_ORDER,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        resource_limits: ExecutionResourceLimits | None = None,
        float_policy: str | None = None,
        recursion_limit: int | None = None,
        **kwargs: object,
    ) -> "ShardLoomContext":
        """Create a source-tree context without running commands."""

        return cls(
            ShardLoomClient.from_repo(
                repo_root=repo_root,
                profile_order=profile_order,
                **({} if float_policy is None else {"float_policy": float_policy}),
                **({} if recursion_limit is None else {"recursion_limit": recursion_limit}),
                **kwargs,
            ),
            engine=engine,
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, resource_limits=resource_limits,
            float_policy=float_policy,
            recursion_limit=recursion_limit,
        )

    def smoke_check(self, *, check: bool = True) -> _client.PythonClientSmokeReport:
        """Run the no-dataset Python client smoke check."""

        return self.client.smoke_check(check=check)

    def capabilities(
        self,
        scopes: Sequence[str] | None = None,
        *,
        include_input_adapters: bool = True,
        check: bool = True,
    ) -> ContextCapabilities:
        """Collect side-effect-free capability envelopes for common workflow scopes."""

        selected_scopes = (
            tuple(DEFAULT_CAPABILITY_SCOPES) if scopes is None else tuple(scopes)
        )
        views = {
            _normalize_scope_name(scope): self._capability_view(scope, check=check)
            for scope in selected_scopes
        }
        input_adapters = (
            self.client.input_adapters(check=check) if include_input_adapters else None
        )
        return ContextCapabilities(
            status=self.client.status(check=check),
            views=views,
            input_adapters=input_adapters,
        )

    def route(
        self,
        surface: str,
        *,
        input_uri: str | os.PathLike[str] | None = None,
        input_format: str | None = None,
        sql_statement: str | None = None,
        plan_summary: str | None = None,
        requested_output: str = "collect",
        output_ref: str | os.PathLike[str] | None = None,
        execution_policy: str | None = None,
        materialization_policy: str = "bounded",
        evidence_level: str = "runtime_smoke",
        bounded: bool | None = None,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> PublicWorkflowRoute:
        """Return the shared public route envelope before execution."""

        allocation = optional_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )
        return self.client.public_workflow_route(
            surface,
            input_uri=input_uri,
            input_format=input_format,
            sql_statement=sql_statement,
            plan_summary=plan_summary,
            requested_output=requested_output,
            output_ref=output_ref,
            execution_policy="vortex_middle" if execution_policy is None else execution_policy,
            materialization_policy=materialization_policy,
            evidence_level=evidence_level,
            bounded=bounded,
            resources=allocation,
            check=check,
        )

    def run(
        self,
        surface: str,
        *,
        input_uri: str | os.PathLike[str] | None = None,
        input_format: str | None = None,
        sql_statement: str | None = None,
        plan_summary: str | None = None,
        requested_output: str = "collect",
        output_ref: str | os.PathLike[str] | None = None,
        execution_policy: str | None = None,
        materialization_policy: str = "bounded",
        evidence_level: str = "runtime_smoke",
        bounded: bool | None = None,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> PublicWorkflowExecution:
        """Execute a supported query or data workflow with the ShardLoom engine."""

        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )
        return self.client.public_workflow_run(
            surface,
            input_uri=input_uri,
            input_format=input_format,
            sql_statement=sql_statement,
            plan_summary=plan_summary,
            requested_output=requested_output,
            output_ref=output_ref,
            execution_policy="vortex_middle" if execution_policy is None else execution_policy,
            materialization_policy=materialization_policy,
            evidence_level=evidence_level,
            bounded=bounded,
            resources=allocation,
            check=check,
        )

    def prepare(
        self,
        surface: str,
        *,
        input_uri: str | os.PathLike[str],
        output_ref: str | os.PathLike[str],
        input_format: str | None = None,
        plan_summary: str | None = None,
        evidence_level: str = "runtime_smoke",
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> PublicWorkflowExecution:
        """Load or reuse source data in a Vortex file for subsequent execution.

        This prepares source data; it does not prepare or execute a query.
        """

        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )
        return self.client.public_workflow_prepare(
            surface,
            input_uri=input_uri,
            input_format=input_format,
            output_ref=output_ref,
            plan_summary=plan_summary,
            evidence_level=evidence_level,
            resources=allocation,
            check=check,
        )

    def adapters(self, *, check: bool = True) -> CapabilityView:
        """Return adapter capability discovery without probing adapters."""

        return self._capability_view("adapters", check=check)

    def adapter_registry(self, *, check: bool = True) -> OutputEnvelope:
        """Return the no-probe input adapter registry envelope."""

        return self.client.input_adapters(check=check)

    def extension_registry(
        self,
        *,
        manifest_dir: str | None = None,
        check: bool = True,
    ) -> OutputEnvelope:
        """Return the side-effect-free extension registry snapshot."""

        return self.client.extension_registry(manifest_dir=manifest_dir, check=check)

    def extension_inspect(
        self,
        extension_id: str | None = None,
        *,
        manifest_path: str | None = None,
        check: bool = True,
    ) -> OutputEnvelope:
        """Inspect extension manifest metadata without loading extension code."""

        return self.client.extension_inspect(
            extension_id,
            manifest_path=manifest_path,
            check=check,
        )

    def udf_runtime_plan(
        self,
        runtime: str = "unknown",
        *,
        check: bool = True,
    ) -> OutputEnvelope:
        """Return UDF runtime posture, including the admitted built-in fixture."""

        return self.client.udf_runtime_plan(runtime, check=check)

    def udf_registry(self, *, check: bool = True) -> OutputEnvelope:
        """Return the typed UDF registry without executing user UDF code."""

        return self.client.udf_registry(check=check)

    def udf_local_scalar_fixture_smoke(
        self,
        values: Sequence[int | None] | str,
        *,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> OutputEnvelope:
        """Run the built-in deterministic nullable-int64 scalar UDF fixture."""

        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )

        return self.client.udf_local_scalar_fixture_smoke(values, resources=allocation, check=check)

    def embedding_vector_local_fixture_smoke(
        self,
        texts: Sequence[str] | str,
        *,
        query: str | None = None,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> OutputEnvelope:
        """Run the built-in deterministic embedding/vector fixture."""

        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )

        return self.client.embedding_vector_local_fixture_smoke(
            texts,
            query=query,
            resources=allocation,
            check=check,
        )

    def functions(self, *, check: bool = True) -> CapabilityView:
        """Return function capability discovery."""

        return self._capability_view("functions", check=check)

    def operators(self, *, check: bool = True) -> CapabilityView:
        """Return operator capability discovery."""

        return self._capability_view("operators", check=check)

    def sql_support(self, *, check: bool = True) -> CapabilityView:
        """Return SQL capability discovery."""

        return self._capability_view("sql", check=check)

    def dataframe_method_matrix(
        self,
        *,
        check: bool = True,
    ) -> DataFrameMethodCapabilityMatrix:
        """Return the report-only DataFrame/query-builder method capability matrix."""

        return self._capability_view("dataframe", check=check).dataframe_method_matrix

    def front_door_parity_matrix(
        self,
        *,
        check: bool | None = None,
    ) -> FrontDoorParityMatrix:
        """Return SQL/Python/DataFrame front-door parity and broad-gap posture."""

        from ._workflow_catalog import FRONT_DOOR_PARITY_ROWS

        _ = check
        return FrontDoorParityMatrix(rows=FRONT_DOOR_PARITY_ROWS)

    def front_door_semantic_surface_matrix(
        self,
        *,
        check: bool | None = None,
    ) -> FrontDoorSemanticSurfaceMatrix:
        """Return scoped SQL and DataFrame-style semantic claim boundaries."""

        from ._workflow_catalog import FRONT_DOOR_SEMANTIC_SURFACE_ROWS

        _ = check
        return FrontDoorSemanticSurfaceMatrix(rows=FRONT_DOOR_SEMANTIC_SURFACE_ROWS)

    def user_route_capability_report(
        self,
        *,
        check: bool | None = None,
    ) -> UserRouteCapabilityReport:
        """Return user/agent route choices with Vortex normalization boundaries."""

        from ._workflow_catalog import USER_ROUTE_CAPABILITY_ROWS

        _ = check
        return UserRouteCapabilityReport(rows=USER_ROUTE_CAPABILITY_ROWS)

    def user_surface_graduation_matrix(
        self,
        *,
        check: bool | None = None,
    ) -> UserSurfaceGraduationMatrix:
        """Return the 6C user-surface graduation posture matrix."""

        from ._workflow_catalog import USER_SURFACE_GRADUATION_ROWS

        _ = check
        return UserSurfaceGraduationMatrix(rows=USER_SURFACE_GRADUATION_ROWS)

    def local_vortex_primitive_route_report(
        self,
        *,
        check: bool | None = None,
    ) -> LocalVortexPrimitiveRouteReport:
        """Return operation-level local Vortex primitive route coverage."""

        from ._workflow_catalog import LOCAL_VORTEX_PRIMITIVE_ROUTE_ROWS

        _ = check
        return LocalVortexPrimitiveRouteReport(rows=LOCAL_VORTEX_PRIMITIVE_ROUTE_ROWS)


    def source_prepared_state_scope_report(
        self,
        *,
        check: bool | None = None,
    ) -> SourcePreparedStateScopeReport:
        """Return v1 SourceState and prepared-state reuse scope posture."""

        _ = check
        return SourcePreparedStateScopeReport(
            user_routes=self.user_route_capability_report(),
        )

    def local_output_sink_scope_report(
        self,
        *,
        check: bool | None = None,
    ) -> LocalOutputSinkScopeReport:
        """Return v1 local output and sink scope posture."""

        from ._dataframe_catalog import DATAFRAME_METHOD_CAPABILITY_ROWS

        _ = check
        return LocalOutputSinkScopeReport(
            dataframe_methods=DATAFRAME_METHOD_CAPABILITY_ROWS,
            user_routes=self.user_route_capability_report(),
        )

    def dataframe_notebook_package_readiness(
        self,
        *,
        check: bool = True,
    ) -> DataFrameNotebookPackageReadinessReport:
        """Return DataFrame/notebook/package readiness and publication posture."""

        return self._capability_view(
            "dataframe",
            check=check,
        ).dataframe_notebook_package_readiness

    def etl_workflow_matrix(
        self,
        *,
        check: bool = True,
    ) -> ETLWorkflowCapabilityMatrix:
        """Return the report-only ETL workflow capability matrix."""

        return self._capability_view("workflow", check=check).etl_workflow_matrix

    def compatibility_scoreboard(
        self,
        *,
        check: bool = True,
    ) -> UniversalCompatibilityScoreboard:
        """Return the universal source/sink compatibility coverage scoreboard."""

        return self._capability_view(
            "compatibility",
            check=check,
        ).universal_compatibility_scoreboard

    def wrapper_connector_registry(
        self,
        *,
        check: bool = True,
    ) -> WrapperConnectorRegistry:
        """Return the wrapper/connector implementation registry."""

        return self._capability_view(
            "api-surfaces",
            check=check,
        ).wrapper_connector_registry

    def deployment(self, *, check: bool = True) -> CapabilityView:
        """Return deployment/package capability discovery."""

        return self._capability_view("deployment", check=check)

    def observability(self, *, check: bool = True) -> CapabilityView:
        """Return observability/lineage capability discovery."""

        return self._capability_view("observability", check=check)

    def certification(self, *, check: bool = True) -> CapabilityView:
        """Return certification capability discovery."""

        return self._capability_view("certification", check=check)

    def engines(self, *, check: bool = True) -> CapabilityView:
        """Return CG-22 engine-mode capability discovery."""

        return self._capability_view("engines", check=check)

    def workflow_capabilities(self, *, check: bool = True) -> CapabilityView:
        """Return CG-21 workflow capability parity discovery."""

        return self._capability_view("workflow", check=check)

    def remote_api_capabilities(self, *, check: bool = True) -> CapabilityView:
        """Return CG-23 remote/API capability parity discovery."""

        return self._capability_view("remote-api", check=check)

    def cross_cg_capability_parity(self, *, check: bool = True) -> CapabilityView:
        """Return integrated CG-21/CG-22/CG-23 capability parity discovery."""

        return self._capability_view("cross-cg", check=check)

    def engine_selection(
        self,
        *,
        boundedness: str = "snapshot",
        update_mode: str = "snapshot",
        output_mode: str = "snapshot",
        check: bool = False,
    ) -> _client.EngineSelectionPlan:
        """Return engine selection/rejection for this context's requested engine."""

        return self.client.engine_selection_plan(
            self.engine,
            boundedness=boundedness,
            update_mode=update_mode,
            output_mode=output_mode,
            check=check,
        )

    def engine_capability_matrix(self, *, check: bool = True) -> _client.EngineCapabilityMatrix:
        """Return the CG-22 per-engine capability matrix."""

        return self.client.engine_capability_matrix(check=check)

    def workload_certification_dossier(
        self,
        scenario: str = "local-vortex-count",
        *,
        check: bool = True,
    ) -> _client.WorkloadCertificationDossier:
        """Return a cross-CG workload certification dossier."""

        return self.client.workload_certification_dossier(scenario, check=check)

    def claim_gate_closeout(self, *, check: bool = True) -> _client.ClaimGateCloseoutReport:
        """Return the P7 claim-gate and release-readiness closeout report."""

        return self.client.claim_gate_closeout(check=check)

    def compute_capability_matrix(self, *, check: bool = True) -> _client.ComputeCapabilityMatrix:
        """Return the P7.4 report-only compute capability coverage matrix."""

        return self.client.compute_capability_matrix(check=check)

    def semantic_conformance_suite(self, *, check: bool = True) -> _client.SemanticConformanceSuite:
        """Return the P7.4 ShardLoomNative semantic conformance suite."""

        return self.client.semantic_conformance_suite(check=check)

    def sql_parse(
        self,
        statement: str,
        *,
        check: bool = False,
    ) -> UnsupportedWorkflowOperationReport:
        """Return the unsupported report for SQL parsing."""

        return self._sql_unsupported("sql-parse", statement, check=check)

    def sql_bind(
        self,
        statement: str,
        *,
        check: bool = False,
    ) -> UnsupportedWorkflowOperationReport:
        """Return the unsupported report for SQL binding."""

        return self._sql_unsupported("sql-bind", statement, check=check)

    def sql_plan(
        self,
        statement: str,
        *,
        check: bool = False,
    ) -> UnsupportedWorkflowOperationReport:
        """Return the unsupported report for SQL planning."""

        return self._sql_unsupported("sql-plan", statement, check=check)

    def sql_execute(
        self,
        statement: str,
        *,
        check: bool = False,
    ) -> UnsupportedWorkflowOperationReport:
        """Return the unsupported report for SQL execution."""

        return self._sql_unsupported("sql-execute", statement, check=check)

    def sql(
        self,
        statement: str,
        *,
        input: str | os.PathLike[str] | None = None,
        input_format: str | None = None,
        parameters: Mapping[str, object] | None = None,
        relations: Mapping[str, LazyFrame] | None = None,
        check: bool | None = None,
    ) -> LazyFrame:
        """Bind SQL to immutable catalog/query-local plans and typed parameters."""

        _ = check
        return sql_workflow(
            statement,
            input=input,
            input_format=input_format,
            parameters=parameters, relations=self.catalog.bindings(relations),
            client=self.client,
            resources=self.resources, resource_limits=self.resource_limits,
        )

    def register(self, name: str, frame: LazyFrame, *, replace: bool = False) -> LazyFrame:
        """Name an immutable lazy plan in this context without reading its inputs."""
        return self.catalog.register(name, frame, replace=replace)

    def table(self, name: str) -> LazyFrame:
        """Return the currently registered immutable plan snapshot."""
        return self.catalog.table(name)

    def list_tables(self) -> tuple[str, ...]:
        return self.catalog.list()

    def drop_view(self, name: str, *, if_exists: bool = False) -> bool:
        return self.catalog.drop(name, if_exists=if_exists)

    def sequence(
        self,
        start: int,
        end: int,
        *,
        step: int = 1,
        column: str = "value",
    ) -> LazyFrame:
        """Create a scoped source-free sequence for local output runtime."""

        return generated_sequence(
            start,
            end,
            step=step,
            column=column,
            client=self.client,
            resources=self.resources, resource_limits=self.resource_limits,
        )

    def sql_values(
        self,
        values_clause: object,
    ) -> LazyFrame:
        """Create a scoped SQL VALUES generated source for local output runtime."""

        return generated_sql_values(
            values_clause,
            client=self.client,
            resources=self.resources, resource_limits=self.resource_limits,
        )

    def sql_literal_select(
        self,
        expression: object,
    ) -> LazyFrame:
        """Create a scoped SQL literal SELECT generated source for local output runtime."""

        return generated_sql_literal_select(
            expression,
            client=self.client,
            resources=self.resources, resource_limits=self.resource_limits,
        )

    def dataframe_source_free_projection(
        self,
        *expressions: object,
        check: bool | None = None,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> LazyFrame:
        """Create a scoped source-free literal projection for local output runtime."""
        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )

        _ = check
        return generated_dataframe_source_free_projection(
            *expressions,
            client=self.client,
            resources=allocation,
        )

    def dataframe_generated_with_column(
        self,
        name: str,
        expression: object,
        *,
        check: bool | None = None,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> LazyFrame:
        """Create a scoped source-free generated DataFrame with one literal column.

        This is the executable helper for the admitted generated-output row. It
        does not execute broad DataFrame expressions; source-backed generated
        rows and range expressions stay on `ctx.from_rows(...).with_column(...)`
        and `ctx.range(...).with_column(...)`.
        """
        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )

        _ = check
        return generated_dataframe_generated_with_column(
            name,
            expression,
            client=self.client,
            resources=allocation,
        )

    def generated_output_to_object_store(
        self,
        target_uri: str | os.PathLike[str],
        *,
        rows: Sequence[Mapping[str, object]] | None = None,
        staging_path: str | os.PathLike[str] | None = None,
        output_format: str = "jsonl",
        profile: str = "local-emulator",
        idempotency_key: str | None = None,
        allow_overwrite: bool = False,
        rollback_after_commit: bool = False,
        verify_recovery: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> GeneratedObjectStoreOutputReport | UnsupportedWorkflowOperationReport:
        """Write generated rows through the scoped local-emulator object-store route."""

        target_ref = _require_non_empty_text("object-store target URI", target_uri)
        normalized_profile = _require_non_empty_text("object-store profile", profile)
        if _object_store_generated_output_requires_report_only(
            target_ref,
            normalized_profile,
        ):
            return self._source_free_unsupported(
                "object-store-generated-output",
                "object_store_generated_output",
                target_ref,
                check=check,
            )

        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )
        normalized_format = _normalize_generated_object_store_output_format(output_format)
        staging_ref = (
            _require_non_empty_text("object-store generated-output staging path", staging_path)
            if staging_path is not None
            else _generated_object_store_staging_path(target_ref, normalized_format)
        )
        generated_rows = (
            _OBJECT_STORE_GENERATED_OUTPUT_DEFAULT_ROWS if rows is None else rows
        )
        generated_report = from_rows(
            generated_rows,
            client=self.client,
            resources=allocation,
        ).write(
            staging_ref,
            output_format=normalized_format,
            allow_overwrite=True,
            check=check,
        )
        object_store_report = self.client.object_store_write_smoke(
            generated_report.output_path,
            target_ref,
            profile=normalized_profile,
            idempotency_key=idempotency_key,
            allow_overwrite=allow_overwrite,
            rollback_after_commit=rollback_after_commit,
            resources=allocation,
            check=check,
        )
        object_store_recovery_report = None
        if (
            verify_recovery
            and object_store_report.status == "success"
            and object_store_report.field("object_store_write_status") == "committed"
        ):
            object_store_recovery_report = self.client.object_store_write_recovery_smoke(
                target_ref,
                profile=normalized_profile,
                idempotency_key=idempotency_key,
                resources=allocation,
                check=check,
            )
        return GeneratedObjectStoreOutputReport(
            target_uri=target_ref,
            staging_path=generated_report.output_path,
            output_format=normalized_format,
            provider_profile=normalized_profile,
            generated_report=generated_report,
            object_store_report=object_store_report,
            object_store_recovery_report=object_store_recovery_report,
        )

    def generated_output_to_partitioned_object_store(
        self,
        partition_root_uri: str | os.PathLike[str],
        *,
        partition_values: Mapping[str, object],
        rows: Sequence[Mapping[str, object]] | None = None,
        staging_path: str | os.PathLike[str] | None = None,
        output_format: str = "jsonl",
        profile: str = "local-emulator",
        output_file_name: str | os.PathLike[str] | None = None,
        idempotency_key: str | None = None,
        allow_overwrite: bool = False,
        rollback_after_commit: bool = False,
        verify_recovery: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> GeneratedPartitionedObjectStoreOutputReport | UnsupportedWorkflowOperationReport:
        """Write generated rows into a local-emulator partition path and verify discovery."""

        root_ref = _require_non_empty_text(
            "partitioned object-store generated-output root URI",
            partition_root_uri,
        )
        normalized_profile = _require_non_empty_text("object-store profile", profile)
        if _object_store_generated_output_requires_report_only(root_ref, normalized_profile):
            return self._source_free_unsupported(
                "object-store-generated-output",
                "object_store_generated_output",
                root_ref,
                check=check,
            )

        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )
        normalized_format = _normalize_generated_object_store_output_format(output_format)
        partition_segments = _normalize_generated_output_partition_segments(partition_values)
        file_name = _generated_partition_output_file_name(output_file_name, normalized_format)
        target_ref = str(Path(root_ref).joinpath(*partition_segments, file_name))
        generated_object_store_report = self.generated_output_to_object_store(
            target_ref,
            rows=rows,
            staging_path=staging_path,
            output_format=normalized_format,
            profile=normalized_profile,
            idempotency_key=idempotency_key,
            allow_overwrite=allow_overwrite,
            rollback_after_commit=rollback_after_commit,
            verify_recovery=verify_recovery,
            resources=allocation,
            check=check,
        )
        if isinstance(generated_object_store_report, UnsupportedWorkflowOperationReport):
            return generated_object_store_report

        partition_discovery_report = self.object_store_partition_discovery_smoke(
            root_ref,
            profile=normalized_profile,
            partition_columns=tuple(
                segment.split("=", 1)[0] for segment in partition_segments
            ),
            resources=allocation,
            check=check,
        )
        return GeneratedPartitionedObjectStoreOutputReport(
            partition_root_uri=root_ref,
            partition_values={
                key: value
                for key, value in (
                    segment.split("=", 1) for segment in partition_segments
                )
            },
            partitioned_target_uri=target_ref,
            generated_object_store_report=generated_object_store_report,
            partition_discovery_report=partition_discovery_report,
        )

    def foundry_generated_output(
        self,
        output_ref: str | os.PathLike[str],
        *,
        rows: Sequence[Mapping[str, object]] | None = None,
        evidence_ref: str | os.PathLike[str] | None = None,
        allow_overwrite: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = False,
    ) -> FoundryGeneratedOutputReport | UnsupportedWorkflowOperationReport:
        """Write generated rows through the local Foundry-style dataset proof route."""

        result_ref = _require_non_empty_text("Foundry output reference", output_ref)
        if _foundry_generated_output_requires_report_only(result_ref):
            return self._source_free_unsupported(
                "foundry-generated-output",
                "foundry_generated_output",
                result_ref,
                check=check,
            )

        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )
        result_dataset = Path(result_ref)
        evidence_dataset = (
            Path(_require_non_empty_text("Foundry evidence dataset reference", evidence_ref))
            if evidence_ref is not None
            else _default_foundry_evidence_dataset_path(result_dataset)
        )
        generated_rows = _OBJECT_STORE_GENERATED_OUTPUT_DEFAULT_ROWS if rows is None else rows
        result_part = result_dataset / "part-00000.jsonl"
        generated_report = from_rows(
            generated_rows,
            client=self.client,
            resources=allocation,
        ).write(
            result_part,
            output_format="jsonl",
            allow_overwrite=allow_overwrite,
            check=check,
        )
        if (not isinstance(generated_report, Result)
                or generated_report.status != "success"
                or generated_report.rows_written is None):
            raise ValueError("generated result sink did not report a successful native write")
        result_dataset_report = _write_foundry_style_dataset_metadata(
            result_dataset,
            result_part,
            dataset_role="result_dataset",
            row_count=generated_report.rows_written,
            content_digest=generated_report.output_sha256,
            metadata={
                "source_kind": "memory_rows",
                "output_commit_status": generated_report.output_commit_status,
                "output_native_io_certificate_status": (
                    generated_report.native_io_certificate_status
                ),
            },
        )
        evidence_dataset_report = _write_foundry_style_dataset(
            evidence_dataset,
            (
                {
                    "proof_step": "generated_output",
                    "command": generated_report.envelope.command,
                    "status": generated_report.envelope.status,
                    "fields": generated_report.envelope.field_map,
                    "evidence_summary": generated_report.evidence_summary.as_dict(),
                    "claim_summary": generated_report.claim_summary.as_dict(),
                },
            ),
            dataset_role="evidence_dataset",
            metadata={
                "result_dataset_ref": str(result_dataset),
                "output_commit_status": generated_report.output_commit_status,
                "output_native_io_certificate_status": (
                    generated_report.native_io_certificate_status
                ),
            },
        )
        return FoundryGeneratedOutputReport(
            output_ref=result_ref,
            result_dataset_path=str(result_dataset),
            evidence_dataset_path=str(evidence_dataset),
            generated_report=generated_report,
            result_dataset_report=result_dataset_report,
            evidence_dataset_report=evidence_dataset_report,
        )

    def rest_api_contract_plan(self, *, check: bool = True) -> _client.RestApiContractPlan:
        """Return the CG-23 REST/OpenAPI contract plan."""

        return self.client.rest_api_contract_plan(check=check)

    def serve_discovery_contract(
        self,
        *,
        bind: str = "127.0.0.1:8787",
        check: bool = True,
    ) -> _client.RestApiDiscoveryContract:
        """Return `serve --mode discovery` contract output without starting a server."""

        return self.client.serve_discovery_contract(bind=bind, check=check)

    def rest_api_plan_preview(
        self,
        scenario: str = "certified-local-batch",
        *,
        check: bool = True,
    ) -> _client.RestApiPlanPreview:
        """Return a side-effect-free REST plan preview scenario."""

        return self.client.rest_api_plan_preview(scenario, check=check)

    def rest_api_local_lifecycle(
        self,
        scenario: str = "certified-local-batch",
        *,
        check: bool = True,
    ) -> _client.RestApiLocalLifecycle:
        """Return the certified local REST lifecycle/result-delivery bundle."""

        return self.client.rest_api_local_lifecycle(scenario, check=check)

    def rest_api_event_stream(
        self,
        scenario: str = "certified-live-fixture",
        *,
        check: bool = True,
    ) -> _client.RestApiEventStream:
        """Return the live/hybrid REST event stream contract bundle."""

        return self.client.rest_api_event_stream(scenario, check=check)

    def rest_api_security_governance(
        self,
        scenario: str = "safe-local-default",
        *,
        check: bool = True,
    ) -> _client.RestApiSecurityGovernance:
        """Return the REST security/governance/observability/agent contract bundle."""

        return self.client.rest_api_security_governance(scenario, check=check)

    def rest_api_data_plane(
        self,
        scenario: str = "artifact-reference-default",
        *,
        check: bool = True,
    ) -> _client.RestApiDataPlane:
        """Return the REST data-plane/standards boundary contract bundle."""

        return self.client.rest_api_data_plane(scenario, check=check)

    def live_change_contract_plan(self, *, check: bool = True) -> _client.LiveChangeContractPlan:
        """Return the CG-22 live change contract."""

        return self.client.live_change_contract_plan(check=check)

    def live_fixture_run(
        self,
        operator: str = "filter",
        argument: str | Sequence[str] | None = None,
        *,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> _client.LiveFixtureRunReport:
        """Run the explicit CG-22 in-memory live fixture."""

        allocation = resolve_resources(
            memory_gb=memory_gb,
            memory_bytes=memory_bytes,
            max_parallelism=max_parallelism,
            resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )

        return self.client.live_fixture_run(operator, argument, resources=allocation, check=check)

    def hybrid_overlay_run(
        self,
        operator: str = "filter",
        argument: str | Sequence[str] | None = None,
        *,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> _client.HybridOverlayRunReport:
        """Run the explicit CG-22 in-memory hybrid overlay fixture."""

        allocation = resolve_resources(
            memory_gb=memory_gb,
            memory_bytes=memory_bytes,
            max_parallelism=max_parallelism,
            resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )

        return self.client.hybrid_overlay_run(operator, argument, resources=allocation, check=check)

    def live_hybrid_state_transition_smoke(
        self,
        *,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> _client.LiveHybridStateTransitionReport:
        """Run the bounded CG-22 state-transition retry/cancel/cleanup fixture."""

        allocation = resolve_resources(
            memory_gb=memory_gb,
            memory_bytes=memory_bytes,
            max_parallelism=max_parallelism,
            resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )

        return self.client.live_hybrid_state_transition_smoke(resources=allocation, check=check)

    def live_hybrid_durable_checkpoint_smoke(
        self,
        checkpoint_dir: str | os.PathLike[str],
        *,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> _client.LiveHybridDurableCheckpointReport:
        """Run the bounded CG-22 local checkpoint/changelog fixture."""

        allocation = resolve_resources(
            memory_gb=memory_gb,
            memory_bytes=memory_bytes,
            max_parallelism=max_parallelism,
            resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )

        return self.client.live_hybrid_durable_checkpoint_smoke(
            checkpoint_dir,
            resources=allocation,
            check=check,
        )

    def distributed_local_fixture_run(
        self,
        worker_count: int = 2,
        fault_mode: str = "none",
        *,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> _client.LocalDistributedFixtureRunReport:
        """Run the scoped local distributed coordinator/worker fixture."""

        allocation = resolve_resources(
            memory_gb=memory_gb,
            memory_bytes=memory_bytes,
            max_parallelism=max_parallelism,
            resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )

        return self.client.distributed_local_fixture_run(
            worker_count,
            fault_mode,
            resources=allocation,
            check=check,
        )

    def read_vortex(
        self,
        uri: str | os.PathLike[str],
        *,
        schema: Mapping[str, object] | None = None,
    ) -> LazyFrame:
        """Declare a lazy native Vortex source using this context's client."""

        return read_vortex(uri, schema=schema, client=self.client, engine_mode=self.engine, resources=self.resources, resource_limits=self.resource_limits)

    def read(
        self,
        uri: str | os.PathLike[str],
        *,
        input_format: str | None = None,
        schema: Mapping[str, object] | None = None,
    ) -> LazyFrame:
        """Declare a lazy local source with an optional explicit collection format."""

        return read_source(uri, input_format=input_format, schema=schema, client=self.client, engine_mode=self.engine, resources=self.resources, resource_limits=self.resource_limits)

    def read_csv(
        self,
        uri: str | os.PathLike[str],
        *,
        schema: Mapping[str, object] | None = None,
    ) -> LazyFrame:
        """Declare a lazy CSV source using this context's execution settings."""

        return read_csv(uri, schema=schema, client=self.client, engine_mode=self.engine, resources=self.resources, resource_limits=self.resource_limits)

    def read_tsv(
        self,
        uri: str | os.PathLike[str],
        *,
        schema: Mapping[str, object] | None = None,
    ) -> LazyFrame:
        """Declare a lazy quoted TAB-delimited source using this context's execution settings."""

        return read_tsv(uri, schema=schema, client=self.client, engine_mode=self.engine, resources=self.resources, resource_limits=self.resource_limits)

    def read_json(
        self,
        uri: str | os.PathLike[str],
        *,
        schema: Mapping[str, object] | None = None,
    ) -> LazyFrame:
        """Declare a lazy JSON/NDJSON source using this context's execution settings."""

        return read_json(uri, schema=schema, client=self.client, engine_mode=self.engine, resources=self.resources, resource_limits=self.resource_limits)

    def read_parquet(
        self,
        uri: str | os.PathLike[str],
        *,
        schema: Mapping[str, object] | None = None,
    ) -> LazyFrame:
        """Declare a lazy Parquet source using this context's execution settings."""

        return read_parquet(uri, schema=schema, client=self.client, engine_mode=self.engine, resources=self.resources, resource_limits=self.resource_limits)

    def read_arrow_ipc(
        self,
        uri: str | os.PathLike[str],
        *,
        schema: Mapping[str, object] | None = None,
    ) -> LazyFrame:
        """Declare a lazy Arrow IPC source using this context's execution settings."""

        return read_arrow_ipc(uri, schema=schema, client=self.client, engine_mode=self.engine, resources=self.resources, resource_limits=self.resource_limits)

    def read_avro(
        self,
        uri: str | os.PathLike[str],
        *,
        schema: Mapping[str, object] | None = None,
    ) -> LazyFrame:
        """Declare a lazy Avro source using this context's execution settings."""

        return read_avro(uri, schema=schema, client=self.client, engine_mode=self.engine, resources=self.resources, resource_limits=self.resource_limits)

    def read_orc(
        self,
        uri: str | os.PathLike[str],
        *,
        schema: Mapping[str, object] | None = None,
    ) -> LazyFrame:
        """Declare a lazy ORC source using this context's execution settings."""

        return read_orc(uri, schema=schema, client=self.client, engine_mode=self.engine, resources=self.resources, resource_limits=self.resource_limits)

    def prepare_vortex(
        self,
        source_path: str | os.PathLike[str],
        target_vortex_path: str | os.PathLike[str] | None = None,
        *,
        input_format: str | None = None,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        allow_overwrite: bool = False,
        certification_level: str = "ingest_certified",
        reuse: bool = True,
        check: bool = True,
    ) -> _client.VortexIngestSmokeReport:
        """Load a local input file into a Vortex file at the selected destination."""

        resources = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )
        if target_vortex_path is None:
            raise ValueError("prepare_vortex requires target_vortex_path")
        return self.session().prepare_vortex(
            source_path,
            target_vortex_path,
            input_format=input_format,
            allow_overwrite=allow_overwrite,
            certification_level=certification_level,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism,
            reuse=reuse,
            check=check,
        ).report

    def object_store_read_smoke(
        self,
        local_object_path: str | os.PathLike[str],
        *,
        profile: str = "local-emulator",
        byte_range: tuple[int, int] | None = None,
        public_fixture_path: str | os.PathLike[str] | None = None,
        fixture_listing: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> OutputEnvelope:
        """Run an explicit object-store read smoke for an admitted fixture profile."""
        allocation = resolve_resources(
            memory_gb=memory_gb,
            memory_bytes=memory_bytes,
            max_parallelism=max_parallelism,
            resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )

        return self.client.object_store_read_smoke(
            local_object_path,
            profile=profile,
            byte_range=byte_range,
            public_fixture_path=public_fixture_path,
            fixture_listing=fixture_listing,
            resources=allocation,
            check=check,
        )

    def object_store_partition_discovery_smoke(
        self,
        local_partition_root: str | os.PathLike[str],
        *,
        profile: str = "local-emulator",
        partition_columns: Sequence[str] | None = None,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> OutputEnvelope:
        """Run scoped local-emulator key=value partition discovery."""
        allocation = resolve_resources(
            memory_gb=memory_gb,
            memory_bytes=memory_bytes,
            max_parallelism=max_parallelism,
            resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )

        return self.client.object_store_partition_discovery_smoke(
            local_partition_root,
            profile=profile,
            partition_columns=partition_columns,
            resources=allocation,
            check=check,
        )

    def object_store_write_smoke(
        self,
        source_path: str | os.PathLike[str],
        target_object_path: str | os.PathLike[str],
        *,
        profile: str = "local-emulator",
        idempotency_key: str | None = None,
        allow_overwrite: bool = False,
        rollback_after_commit: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> OutputEnvelope:
        """Run the explicit local-emulator staged object-store write smoke."""
        allocation = resolve_resources(
            memory_gb=memory_gb,
            memory_bytes=memory_bytes,
            max_parallelism=max_parallelism,
            resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )

        return self.client.object_store_write_smoke(
            source_path,
            target_object_path,
            profile=profile,
            idempotency_key=idempotency_key,
            allow_overwrite=allow_overwrite,
            rollback_after_commit=rollback_after_commit,
            resources=allocation,
            check=check,
        )

    def object_store_write_recovery_smoke(
        self,
        target_object_path: str | os.PathLike[str],
        *,
        profile: str = "local-emulator",
        idempotency_key: str | None = None,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> OutputEnvelope:
        """Run local-emulator object-store write recovery replay."""
        allocation = resolve_resources(
            memory_gb=memory_gb,
            memory_bytes=memory_bytes,
            max_parallelism=max_parallelism,
            resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )

        return self.client.object_store_write_recovery_smoke(
            target_object_path,
            profile=profile,
            idempotency_key=idempotency_key,
            resources=allocation,
            check=check,
        )

    def local_table_metadata_read_smoke(
        self,
        *,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> OutputEnvelope:
        """Run the scoped local-manifest table metadata read smoke."""
        allocation = resolve_resources(
            memory_gb=memory_gb,
            memory_bytes=memory_bytes,
            max_parallelism=max_parallelism,
            resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )

        return self.client.local_table_metadata_read_smoke(resources=allocation, check=check)

    def local_table_append_commit_rehearsal_smoke(
        self,
        target_manifest_path: str | os.PathLike[str],
        *,
        profile: str = "local-manifest",
        idempotency_key: str | None = None,
        allow_overwrite: bool = False,
        rollback_after_commit: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> OutputEnvelope:
        """Run the local-manifest table append commit rehearsal smoke."""
        allocation = resolve_resources(
            memory_gb=memory_gb,
            memory_bytes=memory_bytes,
            max_parallelism=max_parallelism,
            resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )

        return self.client.local_table_append_commit_rehearsal_smoke(
            target_manifest_path,
            profile=profile,
            idempotency_key=idempotency_key,
            allow_overwrite=allow_overwrite,
            rollback_after_commit=rollback_after_commit,
            resources=allocation,
            check=check,
        )

    def local_table_commit_recovery_smoke(
        self,
        target_manifest_path: str | os.PathLike[str],
        *,
        profile: str = "local-manifest",
        idempotency_key: str | None = None,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> OutputEnvelope:
        """Run the local-manifest table commit recovery smoke."""
        allocation = resolve_resources(
            memory_gb=memory_gb,
            memory_bytes=memory_bytes,
            max_parallelism=max_parallelism,
            resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )

        return self.client.local_table_commit_recovery_smoke(
            target_manifest_path,
            profile=profile,
            idempotency_key=idempotency_key,
            resources=allocation,
            check=check,
        )

    def sqlite_local_import_export_smoke(
        self,
        database_path: str | os.PathLike[str],
        *,
        table: str,
        export_jsonl: str | os.PathLike[str],
        roundtrip_db: str | os.PathLike[str],
        order_by: str | None = None,
        allow_overwrite: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> OutputEnvelope:
        """Run the local SQLite file import/export fixture smoke."""
        allocation = resolve_resources(
            memory_gb=memory_gb,
            memory_bytes=memory_bytes,
            max_parallelism=max_parallelism,
            resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )

        return self.client.sqlite_local_import_export_smoke(
            database_path,
            table=table,
            export_jsonl=export_jsonl,
            roundtrip_db=roundtrip_db,
            order_by=order_by,
            allow_overwrite=allow_overwrite,
            resources=allocation,
            check=check,
        )

    def session(
        self, *, session_id: str | None = None,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        resource_limits: ExecutionResourceLimits | None = None,
        float_policy: str | None = None,
        recursion_limit: int | None = None,
    ) -> ShardLoomSession:
        """Return a compatibility session sharing this context's lifetime.

        The unconfigured session also owns this context's prepared-artifact
        cache. Closing either facade revokes work through the shared client.
        """

        self.client._ensure_open()
        if float_policy is not None:
            from ._native_backend import normalize_float_policy
            if normalize_float_policy(float_policy) != self.float_policy:
                raise ValueError("session float_policy must match its context's immutable policy")
        if recursion_limit is not None:
            from ._native_backend import normalize_recursion_limit
            if normalize_recursion_limit(recursion_limit) != self.recursion_limit:
                raise ValueError("session recursion_limit must match its context's immutable policy")
        shared = all(value is None for value in (
            session_id, memory_gb, memory_bytes, max_parallelism, resources, resource_limits,
        ))
        if shared and self._preparation_session is not None:
            return self._preparation_session
        allocation = optional_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=merge_resource_limits(self.resource_limits, resource_limits), origin="session",
        )
        result = ShardLoomSession(
            self.client,
            engine=self.engine,
            session_id=session_id,
            resources=allocation,
            resource_limits=merge_resource_limits(self.resource_limits, resource_limits),
        )
        if shared:
            self._preparation_session = result
        return result

    def from_result(
        self, result: object, *, memory_gb: int | None = None,
        memory_bytes: int | None = None, max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> LazyFrame:
        """Reuse completed native data through its actual retained owner."""
        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )
        return from_result(result, client=self.client, engine_mode=self.engine,
                           resources=allocation, resource_limits=self.resource_limits)

    def binary_object(self, data: bytes, *, resources: ExecutionResources | None = None):
        """Copy bytes into a managed native object with lazy explicit reads."""
        return self._binary_object_call("binary_object", data, resources=resources)

    def external_binary_object(
        self, path: str | os.PathLike[str], *, start: int, end: int,
        resources: ExecutionResources | None = None,
    ):
        """Reference [start, end) in a caller-owned local file without copying it."""
        return self._binary_object_call("external_binary_object", path, start, end, resources=resources)

    def binary_object_store(
        self, directory: str | os.PathLike[str], *, max_bytes: int,
        resources: ExecutionResources | None = None,
    ):
        """Create private temporary object storage with an explicit byte ceiling.

        The existing parent directory remains caller-owned. Managed files are
        retained by their session, results and readers until their final owner.
        """
        return self._binary_object_call("binary_object_store", directory, max_bytes, resources=resources)

    def import_binary_object(self, value: object, *, resources: ExecutionResources | None = None):
        """Admit another context's actual object owner under this allocation."""
        return self._binary_object_call("import_binary_object", value, resources=resources)

    def binary_object_snapshot(self, *, resources: ExecutionResources | None = None):
        """Inspect object ownership and explicit payload-read counters."""
        return self._binary_object_call("binary_object_snapshot", resources=resources)

    def _binary_object_call(self, method, *args, resources=None):
        from ._native_backend import _checked_native_call, native_resources

        allocation = resolve_resources(
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )
        backend = self.client._native_backend_for(allocation)
        options = {"resources": native_resources(backend.module, allocation)}
        if method != "binary_object_snapshot":
            options["timeout"] = backend.timeout
        return _checked_native_call(getattr(backend.session, method), *args, **options)

    def from_rows(
        self, rows: Sequence[Mapping[str, object]], *, schema: Mapping[str, object] | None = None,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> LazyFrame:
        """Declare native rows; use an explicit schema for rich types or empty columns."""
        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )

        return from_rows(rows, schema=schema, client=self.client, resources=allocation)

    def from_batches(
        self, batches: object, *, schema: Mapping[str, object], streaming: bool = False,
    ) -> LazyFrame:
        """Declare resident or explicit streaming input without consuming it."""
        return from_batches(batches, schema=schema, streaming=streaming, client=self.client, resources=self.resources, resource_limits=self.resource_limits)

    def literal_table(
        self, rows: Sequence[Mapping[str, object]], *, schema: Mapping[str, object] | None = None,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> LazyFrame:
        """Declare a literal table through this context's native engine."""
        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )

        return generated_literal_table(rows, schema=schema, client=self.client, resources=allocation)

    def range(
        self,
        start: int,
        end: int,
        *,
        step: int = 1,
        column: str = "value",
    ) -> LazyFrame:
        """Create a scoped ShardLoom-native range generator using this context's client."""

        return generated_range(
            start,
            end,
            step=step,
            column=column,
            client=self.client,
            resources=self.resources, resource_limits=self.resource_limits,
        )

    def calendar(
        self,
        start: str | date,
        end: str | date,
        *,
        column: str = "date",
        include_parts: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> LazyFrame:
        """Create a scoped source-free calendar/date dimension using this context's client."""
        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )

        return generated_calendar(
            start,
            end,
            column=column,
            include_parts=include_parts,
            client=self.client,
            resources=allocation,
        )

    def from_pandas(
        self,
        dataframe: object,
        *,
        schema: Mapping[str, object] | None = None,
        check: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> LazyFrame | UnsupportedWorkflowOperationReport:
        """Normalize a bounded pandas input into native scalar rows."""
        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )

        return from_pandas(
            dataframe,
            schema=schema,
            client=self.client,
            engine_mode=self.engine,
            check=check,
            resources=allocation,
        )

    def from_arrow_table(
        self,
        table: object,
        *,
        schema: Mapping[str, object] | None = None,
        check: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> LazyFrame | UnsupportedWorkflowOperationReport:
        """Import a columnar input directly when using the native transport.

        Native results from the same session retain their existing owner.
        The subprocess transport uses the explicit bounded row adapter.
        """
        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )

        return from_arrow_table(
            table,
            schema=schema,
            client=self.client,
            engine_mode=self.engine,
            check=check,
            resources=allocation,
        )

    def from_vortex_ipc(
        self,
        array_message: bytes,
        *,
        dtype_message: bytes,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> LazyFrame:
        """Import complete messages for the pinned Vortex provider under this context's grant."""
        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )
        return from_vortex_ipc(
            array_message, dtype_message=dtype_message, client=self.client,
            engine_mode=self.engine, resources=allocation,
        )

    def from_arrow_ipc(
        self,
        source: object,
        *,
        schema: Mapping[str, object] | None = None,
        check: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> LazyFrame | UnsupportedWorkflowOperationReport:
        """Import a snapshot of an Arrow IPC file or stream under the current grant."""
        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )

        return from_arrow_ipc(
            source,
            schema=schema,
            client=self.client,
            engine_mode=self.engine,
            check=check,
            resources=allocation,
        )

    def _capability_view(self, scope: str, *, check: bool) -> CapabilityView:
        normalized = _normalize_scope_name(scope)
        return CapabilityView(
            scope=normalized,
            envelope=self.client.capabilities(normalized, check=check),
        )

    def _sql_unsupported(
        self,
        operation: str,
        statement: str,
        *,
        check: bool,
    ) -> UnsupportedWorkflowOperationReport:
        workflow = LazyFrame(
            source=WorkflowSource("sql", "sql:statement"),
            client=self.client,
            engine_mode=self.engine,
            resources=self.resources, resource_limits=self.resource_limits,
        )
        envelope = self.client.workflow_unsupported_plan(
            operation,
            "sql(statement)",
            statement,
            check=check,
        )
        return UnsupportedWorkflowOperationReport(
            workflow=workflow,
            operation=operation,
            envelope=envelope,
        )

    def _source_free_unsupported(
        self,
        operation: str,
        source_free_case: str,
        target_ref: str,
        *,
        check: bool,
    ) -> UnsupportedWorkflowOperationReport:
        workflow = LazyFrame(
            source=WorkflowSource("generated_source", f"source_free:{source_free_case}"),
            client=self.client,
            engine_mode=self.engine,
            resources=self.resources, resource_limits=self.resource_limits,
        )
        envelope = self.client.workflow_unsupported_plan(
            operation,
            f"source_free({source_free_case})",
            target_ref,
            check=check,
        )
        return UnsupportedWorkflowOperationReport(
            workflow=workflow,
            operation=operation,
            envelope=envelope,
        )


def context(
    *,
    client: ShardLoomClient | None = None,
    engine: str = "auto",
    transport: str | None = None,
    binary: Binary | None = None,
    env: Mapping[str, str] | None = None,
    cwd: str | os.PathLike[str] | None = None,
    repo_root: str | os.PathLike[str] | None = None,
    profile_order: Sequence[str] | None = None,
    timeout: float | None = None,
    memory_gb: int | None = None,
    memory_bytes: int | None = None,
    max_parallelism: int | None = None,
    resources: ExecutionResources | None = None,
    resource_limits: ExecutionResourceLimits | None = None,
    float_policy: str | None = None,
    recursion_limit: int | None = None,
) -> ShardLoomContext:
    """Return a side-effect-free ShardLoom context.

    Native Linux/macOS installations use in-process execution. Windows or an
    explicit binary/repo configuration uses the CLI; `transport` overrides this
    installation choice. Construction does not execute or allocate resources.
    """

    resources = optional_resources(
        memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
        resources=resources, inherited=getattr(client, "resources", None),
        limits=merge_resource_limits(resource_limits, getattr(client, "resource_limits", None)), origin="context",
    )
    if client is not None:
        if any(
            value is not None
            for value in (binary, env, cwd, repo_root, profile_order, timeout, transport)
        ):
            raise ValueError("client cannot be combined with client configuration arguments")
        return ShardLoomContext(client, engine=engine, resources=resources,
                                resource_limits=resource_limits, float_policy=float_policy,
                                recursion_limit=recursion_limit)
    if repo_root is not None:
        return ShardLoomContext.from_repo(
            repo_root,
            binary=binary,
            env=env,
            cwd=cwd,
            profile_order=profile_order or DEFAULT_PROFILE_ORDER,
            timeout=timeout,
            engine=engine,
            transport="subprocess" if transport is None else transport,
            resources=resources,
            resource_limits=resource_limits,
            float_policy=float_policy,
            recursion_limit=recursion_limit,
        )
    return ShardLoomContext.from_env(
        env=env,
        binary=binary,
        cwd=cwd,
        profile_order=profile_order,
        timeout=timeout,
        engine=engine,
        transport=transport,
        resources=resources,
        resource_limits=resource_limits,
        float_policy=float_policy,
        recursion_limit=recursion_limit,
    )


def session(
    *,
    client: ShardLoomClient | None = None,
    engine: str = "auto",
    transport: str | None = None,
    binary: Binary | None = None,
    env: Mapping[str, str] | None = None,
    cwd: str | os.PathLike[str] | None = None,
    repo_root: str | os.PathLike[str] | None = None,
    profile_order: Sequence[str] | None = None,
    timeout: float | None = None,
    session_id: str | None = None,
    memory_gb: int | None = None,
    memory_bytes: int | None = None,
    max_parallelism: int | None = None,
    resources: ExecutionResources | None = None,
    resource_limits: ExecutionResourceLimits | None = None,
    float_policy: str | None = None,
    recursion_limit: int | None = None,
) -> ShardLoomSession:
    """Return a caller-owned local ShardLoom session.

    This is a convenience wrapper over `context(...).session(...)`; constructing
    it does not run the CLI or create a daemon/global cache.
    """

    resources = optional_resources(
        memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
        resources=resources, inherited=getattr(client, "resources", None),
        limits=merge_resource_limits(resource_limits, getattr(client, "resource_limits", None)), origin="session",
    )
    return context(
        client=client,
        engine=engine,
        transport=transport,
        binary=binary,
        env=env,
        cwd=cwd,
        repo_root=repo_root,
        profile_order=profile_order,
        timeout=timeout,
        resources=resources,
        resource_limits=resource_limits,
        float_policy=float_policy,
        recursion_limit=recursion_limit,
    ).session(session_id=session_id)


def _normalize_scope_name(scope: str) -> str:
    normalized = scope.strip().lower().replace("_", "-")
    if normalized == "sql-support":
        return "sql"
    return normalized


def _require_non_empty_text(label: str, value: object) -> str:
    text = str(value).strip()
    if not text:
        raise ValueError(f"{label} must not be empty")
    return text


def _object_store_generated_output_requires_report_only(
    target_ref: str,
    profile: str,
) -> bool:
    if profile != "local-emulator":
        return True
    _scheme, separator, _rest = target_ref.partition("://")
    return bool(separator)


def _normalize_generated_object_store_output_format(output_format: str) -> str:
    normalized = output_format.strip().lower()
    aliases = {
        "json-array": "json",
        "json-lines": "jsonl",
        "ndjson": "jsonl",
        "inline-jsonl": "jsonl",
        "arrow": "arrow-ipc",
        "arrow_ipc": "arrow-ipc",
        "ipc": "arrow-ipc",
        "feather": "arrow-ipc",
        "vtx": "vortex",
    }
    normalized = aliases.get(normalized, normalized)
    if normalized in {"json", "jsonl", "csv", "parquet", "arrow-ipc", "avro", "orc", "vortex"}:
        return normalized
    raise ValueError(
        "object-store generated output currently supports JSON arrays, JSONL, CSV, and "
        "feature-gated Parquet/Arrow IPC/Avro/ORC/Vortex staging formats"
    )


def _generated_object_store_staging_path(target_ref: str, output_format: str) -> str:
    target_path = Path(target_ref)
    parent = target_path.parent
    staging_parent = (
        parent / ".shardloom-generated-output-staging"
        if str(parent) not in {"", "."}
        else Path(".shardloom-generated-output-staging")
    )
    target_name = target_path.name or "generated-output"
    digest = sha256(f"{target_ref}|{output_format}".encode("utf-8")).hexdigest()[:16]
    extension = {
        "json": "json",
        "jsonl": "jsonl",
        "csv": "csv",
        "parquet": "parquet",
        "arrow-ipc": "arrow",
        "avro": "avro",
        "orc": "orc",
        "vortex": "vortex",
    }[output_format]
    return str(staging_parent / f"{target_name}.{digest}.{extension}")


def _normalize_generated_output_partition_segments(
    partition_values: Mapping[str, object],
) -> tuple[str, ...]:
    if not partition_values:
        raise ValueError("partition_values must include at least one key=value partition")
    segments: list[str] = []
    for key, value in partition_values.items():
        normalized_key = _require_safe_partition_path_part("partition key", key)
        normalized_value = _require_safe_partition_path_part("partition value", value)
        if "=" in normalized_key:
            raise ValueError("partition key must not contain '='")
        segments.append(f"{normalized_key}={normalized_value}")
    return tuple(segments)


def _require_safe_partition_path_part(label: str, value: object) -> str:
    text = _require_non_empty_text(label, value)
    if any(separator in text for separator in ("/", "\\")):
        raise ValueError(f"{label} must not contain path separators")
    return text


def _generated_partition_output_file_name(
    output_file_name: str | os.PathLike[str] | None,
    output_format: str,
) -> str:
    if output_file_name is not None:
        return _require_safe_partition_path_part("partition output file name", output_file_name)
    extension = {
        "json": "json",
        "jsonl": "jsonl",
        "csv": "csv",
        "parquet": "parquet",
        "arrow-ipc": "arrow",
        "avro": "avro",
        "orc": "orc",
        "vortex": "vortex",
    }[output_format]
    return f"part-00000.{extension}"


def _foundry_generated_output_requires_report_only(output_ref: str) -> bool:
    _scheme, separator, _rest = output_ref.partition("://")
    return bool(separator)


def _default_foundry_evidence_dataset_path(result_dataset: Path) -> Path:
    if result_dataset.name == "result-dataset":
        return result_dataset.parent / "evidence-dataset"
    return result_dataset.parent / f"{result_dataset.name}-evidence"


def _write_foundry_style_dataset_metadata(
    dataset_path: Path,
    part_path: Path,
    *,
    dataset_role: str,
    row_count: int,
    content_digest: str | None,
    metadata: Mapping[str, object],
) -> Mapping[str, object]:
    dataset_path.mkdir(parents=True, exist_ok=True)
    report: dict[str, object] = {
        "schema_version": "shardloom.python.foundry_style_dataset_output.v1",
        "dataset_role": dataset_role,
        "dataset_api": "local_foundry_style_output_dataset_api",
        "dataset_path": str(dataset_path),
        "part_path": str(part_path),
        "row_count": row_count,
        "content_digest": content_digest,
        "foundry_runtime_invoked": False,
        "foundry_compute_invoked": False,
        "foundry_spark_invoked": False,
        "foundry_output_api_invoked": False,
        "foundry_style_output_api_invoked": True,
        "direct_s3_write_invoked": False,
        "object_store_write_invoked": False,
        "fallback_attempted": False,
        "external_engine_invoked": False,
        "claim_gate_status": "not_claim_grade",
        "metadata": dict(metadata),
    }
    _write_text_workspace_safe(
        dataset_path / "_dataset_metadata.json",
        json.dumps(report, indent=2, sort_keys=True) + "\n",
    )
    return report


def _write_foundry_style_dataset(
    dataset_path: Path,
    rows: Sequence[Mapping[str, object]],
    *,
    dataset_role: str,
    metadata: Mapping[str, object],
) -> Mapping[str, object]:
    dataset_path.mkdir(parents=True, exist_ok=True)
    part_path = dataset_path / "part-00000.jsonl"
    normalized_rows = [dict(row) for row in rows]
    part_text = "".join(
        json.dumps(row, sort_keys=True) + "\n" for row in normalized_rows
    )
    _write_text_workspace_safe(part_path, part_text)
    digest = "sha256:" + sha256(part_text.encode("utf-8")).hexdigest()
    return _write_foundry_style_dataset_metadata(
        dataset_path,
        part_path,
        dataset_role=dataset_role,
        row_count=len(normalized_rows),
        content_digest=digest,
        metadata=metadata,
    )


def _write_text_workspace_safe(
    path: Path,
    content: str,
    *,
    allow_overwrite: bool = True,
) -> None:
    _reject_workspace_unsafe_path(path)
    if not allow_overwrite and (path.exists() or path.is_symlink()):
        raise FileExistsError(f"workspace-safe output target already exists: {path}")
    _ensure_workspace_safe_directory(path.parent)
    _reject_workspace_unsafe_path(path)
    staging_path = path.with_name(
        f".{path.name}.shardloom-tmp-{os.getpid()}-{time_ns()}"
    )
    _reject_workspace_unsafe_path(staging_path)
    try:
        fd = os.open(
            staging_path,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL,
            0o666,
        )
        with os.fdopen(fd, "w", encoding="utf-8") as staged:
            staged.write(content)
            staged.flush()
            os.fsync(staged.fileno())
        _reject_workspace_unsafe_path(path)
        if not allow_overwrite and (path.exists() or path.is_symlink()):
            raise FileExistsError(f"workspace-safe output target already exists: {path}")
        os.replace(staging_path, path)
    except Exception:
        try:
            staging_path.unlink()
        except FileNotFoundError:
            pass
        raise


def _ensure_workspace_safe_directory(path: Path) -> None:
    _reject_workspace_unsafe_path(path)
    path.mkdir(parents=True, exist_ok=True)
    _reject_workspace_unsafe_path(path)
    if not path.is_dir():
        raise NotADirectoryError(f"workspace-safe output parent is not a directory: {path}")


def _reject_workspace_unsafe_path(path: Path) -> None:
    if ".." in path.parts:
        raise ValueError(f"workspace-safe output path must not contain '..': {path}")
    absolute = path if path.is_absolute() else Path.cwd() / path
    for candidate in (absolute, *absolute.parents):
        if candidate.is_symlink():
            raise ValueError(
                f"workspace-safe output path crosses symlink component: {candidate}"
            )
        if candidate.exists():
            break
    if path.exists() and not path.is_dir():
        stat_result = path.stat()
        if getattr(stat_result, "st_nlink", 1) > 1:
            raise ValueError(
                f"workspace-safe output target has multiple hardlinks: {path}"
            )


def _split_csv(value: str | None) -> tuple[str, ...]:
    if value is None:
        return ()
    return tuple(part.strip() for part in value.split(",") if part.strip())


def _field_values(
    fields: Mapping[str, str],
    *,
    exact: Sequence[str] = (),
    suffixes: Sequence[str] = (),
) -> tuple[str, ...]:
    values: list[str] = []
    exact_set = set(exact)
    for key, value in fields.items():
        if key in exact_set or any(key.endswith(suffix) for suffix in suffixes):
            values.append(value)
    return tuple(values)


def _first_field_value(
    fields: Mapping[str, str],
    *,
    exact: Sequence[str] = (),
    suffixes: Sequence[str] = (),
) -> str | None:
    exact_set = set(exact)
    for key in exact:
        value = fields.get(key)
        if value:
            return value
    for key, value in fields.items():
        if key in exact_set:
            continue
        if value and any(key.endswith(suffix) for suffix in suffixes):
            return value
    return None


def _any_field_bool(
    fields: Mapping[str, str],
    *,
    exact: Sequence[str] = (),
    suffixes: Sequence[str] = (),
) -> bool:
    return any(
        _parse_bool(value) is True
        for value in _field_values(fields, exact=exact, suffixes=suffixes)
    )


def _parse_bool(value: str | None) -> bool | None:
    if value is None:
        return None
    normalized = value.strip().lower()
    if normalized == "true":
        return True
    if normalized == "false":
        return False
    return None


def _status_token(value: str | None) -> str:
    if value is None:
        return ""
    return value.strip().lower().replace("-", "_")


def _normalize_engine_mode(engine: str) -> str:
    normalized = engine.strip().lower().replace("_", "-")
    if normalized not in SUPPORTED_ENGINE_MODES:
        raise ValueError(f"engine must be one of {SUPPORTED_ENGINE_MODES}; got {engine!r}")
    return normalized


# Keep existing module imports available without loading reports on every request.
if _TYPE_CHECKING:
    from .client import (
        ClaimGateCloseoutReport as ClaimGateCloseoutReport,
        ComputeCapabilityMatrix as ComputeCapabilityMatrix,
        EngineCapabilityMatrix as EngineCapabilityMatrix,
        EngineSelectionPlan as EngineSelectionPlan,
        HybridOverlayRunReport as HybridOverlayRunReport,
        LiveChangeContractPlan as LiveChangeContractPlan,
        LiveFixtureRunReport as LiveFixtureRunReport,
        LiveHybridDurableCheckpointReport as LiveHybridDurableCheckpointReport,
        LiveHybridStateTransitionReport as LiveHybridStateTransitionReport,
        LocalDistributedFixtureRunReport as LocalDistributedFixtureRunReport,
        PythonClientSmokeReport as PythonClientSmokeReport,
        RestApiContractPlan as RestApiContractPlan,
        RestApiDataPlane as RestApiDataPlane,
        RestApiDiscoveryContract as RestApiDiscoveryContract,
        RestApiEventStream as RestApiEventStream,
        RestApiLocalLifecycle as RestApiLocalLifecycle,
        RestApiPlanPreview as RestApiPlanPreview,
        RestApiSecurityGovernance as RestApiSecurityGovernance,
        SemanticConformanceSuite as SemanticConformanceSuite,
        VortexIngestSmokeReport as VortexIngestSmokeReport,
        WorkloadCertificationDossier as WorkloadCertificationDossier,
    )
    from ._dataframe_catalog import (
        DATAFRAME_FUTURE_CONTRACT_CLASSIFICATION_ROWS as DATAFRAME_FUTURE_CONTRACT_CLASSIFICATION_ROWS,
        DATAFRAME_FUTURE_CONTRACT_CLASSIFICATION_MATRIX as DATAFRAME_FUTURE_CONTRACT_CLASSIFICATION_MATRIX,
        DATAFRAME_METHOD_CAPABILITY_ROWS as DATAFRAME_METHOD_CAPABILITY_ROWS,
    )
    from ._workflow_catalog import (
        LOCAL_VORTEX_PRIMITIVE_ROUTE_ROWS as LOCAL_VORTEX_PRIMITIVE_ROUTE_ROWS,
        USER_SURFACE_GRADUATION_ROWS as USER_SURFACE_GRADUATION_ROWS,
        FRONT_DOOR_SEMANTIC_SURFACE_ROWS as FRONT_DOOR_SEMANTIC_SURFACE_ROWS,
        FRONT_DOOR_PARITY_ROWS as FRONT_DOOR_PARITY_ROWS,
        USER_ROUTE_CAPABILITY_ROWS as USER_ROUTE_CAPABILITY_ROWS,
        ETL_WORKFLOW_CAPABILITY_ROWS as ETL_WORKFLOW_CAPABILITY_ROWS,
    )

__getattr__, __dir__, __all__ = _deferred_exports(
    globals(),
    {
        "ClaimGateCloseoutReport": "client",
        "ComputeCapabilityMatrix": "client",
        "EngineCapabilityMatrix": "client",
        "EngineSelectionPlan": "client",
        "HybridOverlayRunReport": "client",
        "LiveChangeContractPlan": "client",
        "LiveFixtureRunReport": "client",
        "LiveHybridDurableCheckpointReport": "client",
        "LiveHybridStateTransitionReport": "client",
        "LocalDistributedFixtureRunReport": "client",
        "PythonClientSmokeReport": "client",
        "RestApiContractPlan": "client",
        "RestApiDataPlane": "client",
        "RestApiDiscoveryContract": "client",
        "RestApiEventStream": "client",
        "RestApiLocalLifecycle": "client",
        "RestApiPlanPreview": "client",
        "RestApiSecurityGovernance": "client",
        "SemanticConformanceSuite": "client",
        "VortexIngestSmokeReport": "client",
        "WorkloadCertificationDossier": "client",
        "DATAFRAME_FUTURE_CONTRACT_CLASSIFICATION_ROWS": "_dataframe_catalog",
        "DATAFRAME_FUTURE_CONTRACT_CLASSIFICATION_MATRIX": "_dataframe_catalog",
        "DATAFRAME_METHOD_CAPABILITY_ROWS": "_dataframe_catalog",
        "LOCAL_VORTEX_PRIMITIVE_ROUTE_ROWS": "_workflow_catalog",
        "USER_SURFACE_GRADUATION_ROWS": "_workflow_catalog",
        "FRONT_DOOR_SEMANTIC_SURFACE_ROWS": "_workflow_catalog",
        "FRONT_DOOR_PARITY_ROWS": "_workflow_catalog",
        "USER_ROUTE_CAPABILITY_ROWS": "_workflow_catalog",
        "ETL_WORKFLOW_CAPABILITY_ROWS": "_workflow_catalog",
    },
)
