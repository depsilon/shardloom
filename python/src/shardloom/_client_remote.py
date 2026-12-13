# SPDX-License-Identifier: Apache-2.0
"""Inert views of the remote control-plane contracts."""

from __future__ import annotations

from typing import Mapping

from ._client_fields import (
    _csv_values,
    _envelope_external_engine_invoked,
)
from ._compat import dataclass
from .models import OutputEnvelope


class _RestApiSurfaceParityMixin:
    """Common REST parity fields shared by contract, lifecycle, and event views."""

    __slots__ = ()

    @property
    def rest_api_surface_parity_schema_version(self) -> str | None:
        """Return the REST surface parity schema version."""

        return self.envelope.field("rest_api_surface_parity_schema_version")

    @property
    def rest_api_surface_parity_surface_id(self) -> str | None:
        """Return the REST surface identifier used by parity checks."""

        return self.envelope.field("rest_api_surface_parity_surface_id")

    @property
    def rest_api_surface_parity_status(self) -> str | None:
        """Return the REST parity status for this surface."""

        return self.envelope.field("rest_api_surface_parity_status")

    @property
    def rest_api_cli_python_field_parity(self) -> bool:
        """Whether the CLI output exposes the common Python-readable REST fields."""

        return self.envelope.field_bool("rest_api_cli_python_field_parity", False) is True

    @property
    def rest_api_runtime_execution(self) -> bool:
        """Whether the REST parity contract reports runtime execution."""

        return self.envelope.field_bool(
            "rest_api_runtime_execution",
            self.envelope.field_bool("runtime_execution", False),
        ) is True

    @property
    def rest_api_runtime_equivalent_api_claim_allowed(self) -> bool:
        """Whether this surface permits a broad runtime-equivalent REST API claim."""

        return (
            self.envelope.field_bool(
                "rest_api_runtime_equivalent_api_claim_allowed",
                False,
            )
            is True
        )

    @property
    def rest_api_policy_fields(self) -> tuple[str, ...]:
        """Return policy fields every REST surface projects for CLI/Python parity."""

        return _csv_values(self.envelope.field("rest_api_policy_fields"))

    @property
    def rest_api_mode_selection_fields(self) -> tuple[str, ...]:
        """Return execution-mode selection fields every REST surface projects."""

        return _csv_values(self.envelope.field("rest_api_mode_selection_fields"))

    @property
    def rest_api_evidence_fields(self) -> tuple[str, ...]:
        """Return evidence fields every REST surface projects."""

        return _csv_values(self.envelope.field("rest_api_evidence_fields"))

    @property
    def rest_api_evidence_refs(self) -> tuple[str, ...]:
        """Return surface-specific evidence references carried by the REST view."""

        return _csv_values(self.envelope.field("rest_api_evidence_refs"))

    @property
    def rest_api_claim_gate_status(self) -> str | None:
        """Return the REST claim-gate status for this surface."""

        return self.envelope.field("rest_api_claim_gate_status")

    @property
    def rest_api_claim_gate_reason(self) -> str | None:
        """Return the reason behind the REST claim-gate status."""

        return self.envelope.field("rest_api_claim_gate_reason")

    @property
    def rest_api_no_fallback_fields(self) -> tuple[str, ...]:
        """Return no-fallback fields every REST surface projects."""

        return _csv_values(self.envelope.field("rest_api_no_fallback_fields"))

    @property
    def rest_api_fallback_attempted(self) -> bool:
        """Whether REST handling attempted fallback execution."""

        return self.envelope.fallback.attempted or (
            self.envelope.field_bool(
                "rest_api_fallback_attempted",
                self.envelope.field_bool("fallback_attempted", False),
            )
            is True
        )

    @property
    def rest_api_external_engine_invoked(self) -> bool:
        """Whether REST handling invoked an external engine."""

        return (
            self.envelope.field_bool("rest_api_external_engine_invoked", False) is True
            or _envelope_external_engine_invoked(self.envelope)
        )

    @property
    def rest_api_execution_delegated(self) -> bool:
        """Whether REST handling delegated execution."""

        return (
            self.envelope.field_bool(
                "rest_api_execution_delegated",
                self.envelope.field_bool("execution_delegated", False),
            )
            is True
        )

    @property
    def rest_api_no_fallback_no_external_engine(self) -> bool:
        """Whether REST parity proves no fallback, no external engine, and no delegation."""

        explicit = self.envelope.field_bool("rest_api_no_fallback_no_external_engine")
        if explicit is not None:
            return explicit is True
        return not (
            self.rest_api_fallback_attempted
            or self.rest_api_external_engine_invoked
            or self.rest_api_execution_delegated
        )


@dataclass(frozen=True, slots=True)
class RestApiContractPlan(_RestApiSurfaceParityMixin):
    """Typed convenience view over the CG-23 REST/OpenAPI contract report."""

    envelope: OutputEnvelope

    @property
    def api_version(self) -> str | None:
        """Return the REST API version."""

        return self.envelope.field("api_version")

    @property
    def openapi_version(self) -> str | None:
        """Return the declared OpenAPI version."""

        return self.envelope.field("openapi_version")

    @property
    def openapi_contract_path(self) -> str | None:
        """Return the checked-in OpenAPI contract path."""

        return self.envelope.field("openapi_contract_path")

    @property
    def represented_resources(self) -> tuple[str, ...]:
        """Return represented REST resource groups."""

        value = self.envelope.field("represented_resources", "") or ""
        return tuple(part.strip() for part in value.split(",") if part.strip())

    @property
    def discovery_endpoint_paths(self) -> tuple[str, ...]:
        """Return contract-only discovery endpoint paths."""

        value = self.envelope.field("discovery_endpoint_paths", "") or ""
        return tuple(part.strip() for part in value.split(",") if part.strip())

    @property
    def execution_mode_vocabulary(self) -> tuple[str, ...]:
        """Return the shared execution-mode enum declared by the REST contract."""

        value = self.envelope.field("execution_mode_vocabulary", "") or ""
        return tuple(part.strip() for part in value.split(",") if part.strip())

    @property
    def execution_mode_selection_schema_version(self) -> str | None:
        """Return the execution-mode selection report schema version."""

        return self.envelope.field("execution_mode_selection_schema_version")

    @property
    def execution_mode_selection_fields(self) -> tuple[str, ...]:
        """Return REST selection-report fields mirrored from CLI/Python."""

        value = self.envelope.field("execution_mode_selection_fields", "") or ""
        return tuple(part.strip() for part in value.split(",") if part.strip())

    @property
    def rest_execution_mode_support_status(self) -> str | None:
        """Return the REST execution-mode support posture."""

        return self.envelope.field("rest_execution_mode_support_status")

    @property
    def unsupported_execution_mode_diagnostic_code(self) -> str | None:
        """Return the deterministic diagnostic for unsupported REST mode requests."""

        return self.envelope.field("unsupported_execution_mode_diagnostic_code")

    @property
    def rest_runtime_unsupported_schema_version(self) -> str | None:
        """Return the REST runtime unsupported gate schema version."""

        return self.envelope.field("rest_runtime_unsupported_schema_version")

    @property
    def rest_runtime_unsupported_report_id(self) -> str | None:
        """Return the REST runtime unsupported gate report identifier."""

        return self.envelope.field("rest_runtime_unsupported_report_id")

    @property
    def rest_runtime_unsupported_rows(self) -> tuple[str, ...]:
        """Return REST runtime unsupported gate row identifiers."""

        return _csv_values(self.envelope.field("rest_runtime_unsupported_row_order"))

    @property
    def rest_runtime_unsupported_blocked_row_count(self) -> int:
        """Return blocked rows in the REST runtime unsupported gate."""

        return self.envelope.field_int("rest_runtime_unsupported_blocked_row_count", 0) or 0

    @property
    def rest_runtime_unsupported_report_only_row_count(self) -> int:
        """Return report-only rows in the REST runtime unsupported gate."""

        return self.envelope.field_int("rest_runtime_unsupported_report_only_row_count", 0) or 0

    @property
    def rest_runtime_unsupported_diagnostic_codes(self) -> tuple[str, ...]:
        """Return diagnostics declared by the REST runtime unsupported gate."""

        return _csv_values(self.envelope.field("rest_runtime_unsupported_diagnostic_codes"))

    @property
    def rest_runtime_unsupported_claim_gate_status(self) -> str | None:
        """Return the REST runtime unsupported gate claim status."""

        return self.envelope.field("rest_runtime_unsupported_claim_gate_status")

    @property
    def rest_runtime_http_listener_supported(self) -> bool:
        """Whether the REST runtime gate supports an HTTP listener."""

        return self.envelope.field_bool("rest_runtime_http_listener_supported", False) is True

    @property
    def rest_runtime_remote_execution_supported(self) -> bool:
        """Whether the REST runtime gate supports remote execution."""

        return self.envelope.field_bool("rest_runtime_remote_execution_supported", False) is True

    @property
    def rest_runtime_flight_adbc_transport_supported(self) -> bool:
        """Whether the REST runtime gate supports Flight/ADBC transport."""

        return (
            self.envelope.field_bool(
                "rest_runtime_flight_adbc_transport_supported",
                False,
            )
            is True
        )

    @property
    def rest_runtime_external_broker_supported(self) -> bool:
        """Whether the REST runtime gate supports external brokers."""

        return self.envelope.field_bool("rest_runtime_external_broker_supported", False) is True

    @property
    def rest_runtime_dependency_expansion_allowed(self) -> bool:
        """Whether dependency-expanded server work is currently allowed."""

        return (
            self.envelope.field_bool(
                "rest_runtime_dependency_expansion_allowed",
                False,
            )
            is True
        )

    @property
    def rest_runtime_no_server_no_fallback_no_external_engine(self) -> bool:
        """Whether REST runtime posture preserves no-server/no-fallback boundaries."""

        return (
            self.envelope.field_bool("rest_runtime_server_started", True) is False
            and self.envelope.field_bool("rest_runtime_network_listener_opened", True) is False
            and self.envelope.field_bool("rest_runtime_external_engine_invoked", True) is False
            and self.envelope.field_bool("rest_runtime_fallback_attempted", True) is False
        )

    @property
    def contract_artifact_checked_in(self) -> bool:
        """Whether the checked-in OpenAPI contract artifact is reported present."""

        return self.envelope.field_bool("openapi_contract_artifact_checked_in", False) is True

    @property
    def server_started(self) -> bool:
        """Whether the command started a server."""

        return self.envelope.field_bool("server_started", False) is True

    @property
    def network_listener_opened(self) -> bool:
        """Whether the command opened a network listener."""

        return self.envelope.field_bool("network_listener_opened", False) is True

    @property
    def fallback_attempted(self) -> bool:
        """Whether the command attempted fallback execution."""

        return (
            self.envelope.fallback.attempted
            or self.envelope.field_bool("fallback_attempted", False) is True
        )


@dataclass(frozen=True, slots=True)
class RestApiDiscoveryContract(RestApiContractPlan):
    """Typed view over `serve --mode discovery` contract-only output."""

    @property
    def bind(self) -> str | None:
        """Return the requested bind address."""

        return self.envelope.field("bind")

    @property
    def server_mode(self) -> str | None:
        """Return the requested server mode."""

        return self.envelope.field("server_mode")

    @property
    def contract_only(self) -> bool:
        """Whether `serve` stayed in contract-only mode."""

        return self.envelope.field_bool("serve_command_contract_only", False) is True


@dataclass(frozen=True, slots=True)
class RestApiPlanPreview(_RestApiSurfaceParityMixin):
    """Typed view over the CG-23 plan/explain/validate/certification preview."""

    envelope: OutputEnvelope

    @property
    def scenario(self) -> str | None:
        """Return the deterministic preview fixture scenario."""

        return self.envelope.field("scenario")

    @property
    def preview_status(self) -> str | None:
        """Return the preview status."""

        return self.envelope.field("preview_status")

    @property
    def plan_handle(self) -> str | None:
        """Return the stable plan handle."""

        return self.envelope.field("plan_handle")

    @property
    def operations(self) -> tuple[str, ...]:
        """Return supported plan-preview operations."""

        value = self.envelope.field("preview_operations", "") or ""
        return tuple(part.strip() for part in value.split(",") if part.strip())

    @property
    def stage_order(self) -> tuple[str, ...]:
        """Return the preview stage order."""

        value = self.envelope.field("stage_order", "") or ""
        return tuple(part.strip() for part in value.split(",") if part.strip())

    @property
    def stage_statuses(self) -> Mapping[str, str]:
        """Return per-stage status values keyed by stage id."""

        statuses: dict[str, str] = {}
        for stage in self.stage_order:
            value = self.envelope.field(f"{stage}_stage_status")
            if value is not None:
                statuses[stage] = value
        return statuses

    @property
    def problem_details_emitted(self) -> bool:
        """Whether the preview emitted problem-details fields."""

        return self.envelope.field_bool("problem_details_emitted", False) is True

    @property
    def problem_details_type(self) -> str | None:
        """Return the problem-details type URI, if any."""

        value = self.envelope.field("problem_details_type")
        return None if value in {None, "none"} else value

    @property
    def problem_details_status(self) -> int | None:
        """Return the problem-details HTTP status, if any."""

        value = self.envelope.field("problem_details_status")
        if value in {None, "none"}:
            return None
        return int(value)

    @property
    def problem_details_diagnostic_code(self) -> str | None:
        """Return the problem-details diagnostic code, if any."""

        value = self.envelope.field("problem_details_diagnostic_code")
        return None if value in {None, "none"} else value

    @property
    def unsupported_reason(self) -> str | None:
        """Return the deterministic unsupported reason, if any."""

        value = self.envelope.field("unsupported_reason")
        return None if value in {None, "none"} else value

    @property
    def server_started(self) -> bool:
        """Whether the preview started a server."""

        return self.envelope.field_bool("server_started", False) is True

    @property
    def network_listener_opened(self) -> bool:
        """Whether the preview opened a listener."""

        return self.envelope.field_bool("network_listener_opened", False) is True

    @property
    def runtime_execution(self) -> bool:
        """Whether the preview executed runtime work."""

        return self.envelope.field_bool("runtime_execution", False) is True

    @property
    def fallback_attempted(self) -> bool:
        """Whether the preview attempted fallback execution."""

        return (
            self.envelope.fallback.attempted
            or self.envelope.field_bool("fallback_attempted", False) is True
        )

    @property
    def execution_delegated(self) -> bool:
        """Whether the preview delegated execution to any external engine."""

        return self.envelope.field_bool("execution_delegated", False) is True


@dataclass(frozen=True, slots=True)
class RestApiLocalLifecycle(_RestApiSurfaceParityMixin):
    """Typed view over the CG-23 certified local lifecycle and result delivery bundle."""

    envelope: OutputEnvelope

    @property
    def scenario(self) -> str | None:
        """Return the deterministic lifecycle scenario."""

        return self.envelope.field("scenario")

    @property
    def lifecycle_status(self) -> str | None:
        """Return the lifecycle status."""

        return self.envelope.field("lifecycle_status")

    @property
    def engine_mode(self) -> str | None:
        """Return the engine mode routed through the local lifecycle."""

        return self.envelope.field("engine_mode")

    @property
    def control_plane_invoked(self) -> bool:
        """Whether the local lifecycle control-plane envelope was invoked."""

        return self.envelope.field_bool("control_plane_invoked", False) is True

    @property
    def control_plane_scope(self) -> str | None:
        """Return the local control-plane scope."""

        return self.envelope.field("control_plane_scope")

    @property
    def network_policy(self) -> str | None:
        """Return the lifecycle network policy."""

        return self.envelope.field("network_policy")

    @property
    def checkpoint_state_posture(self) -> str | None:
        """Return the checkpoint/state posture."""

        return self.envelope.field("checkpoint_state_posture")

    @property
    def query_id(self) -> str | None:
        """Return the query handle."""

        return self.envelope.field("query_id")

    @property
    def result_ref(self) -> str | None:
        """Return the result reference, if available."""

        value = self.envelope.field("result_ref")
        return None if value in {None, "none"} else value

    @property
    def lifecycle_operations(self) -> tuple[str, ...]:
        """Return supported lifecycle operations."""

        value = self.envelope.field("lifecycle_operations", "") or ""
        return tuple(part.strip() for part in value.split(",") if part.strip())

    @property
    def result_policies(self) -> tuple[str, ...]:
        """Return result policy materialization summaries."""

        value = self.envelope.field("result_policies", "") or ""
        return tuple(part.strip() for part in value.split(",") if part.strip())

    @property
    def inline_json_available(self) -> bool:
        """Whether inline JSON result delivery is available."""

        return self.envelope.field_bool("inline_json_available", False) is True

    @property
    def vortex_artifact_available(self) -> bool:
        """Whether a high-fidelity Vortex artifact result is available."""

        return self.envelope.field_bool("vortex_artifact_available", False) is True

    @property
    def arrow_ipc_materialization(self) -> str | None:
        """Return the Arrow IPC materialization classification."""

        return self.envelope.field("arrow_ipc_materialization")

    @property
    def arrow_ipc_certified_native(self) -> bool:
        """Whether Arrow IPC is certified as native full-fidelity output."""

        return self.envelope.field_bool("arrow_ipc_certified_native", False) is True

    @property
    def result_ttl_seconds(self) -> int:
        """Return local result TTL in seconds."""

        return self.envelope.field_int("result_ttl_seconds", 0) or 0

    @property
    def cleanup_required(self) -> bool:
        """Whether lifecycle cleanup is required."""

        return self.envelope.field_bool("cleanup_required", False) is True

    @property
    def non_certified_path_blocked(self) -> bool:
        """Whether an uncertified path was blocked before execution."""

        return self.envelope.field_bool("non_certified_path_blocked", False) is True

    @property
    def cancellation_status(self) -> str | None:
        """Return cancellation state."""

        return self.envelope.field("cancellation_status")

    @property
    def retry_status(self) -> str | None:
        """Return retry state."""

        return self.envelope.field("retry_status")

    @property
    def live_fixture_invoked(self) -> bool:
        """Whether the in-memory live fixture runtime was invoked."""

        return self.envelope.field_bool("live_fixture_invoked", False) is True

    @property
    def hybrid_fixture_invoked(self) -> bool:
        """Whether the in-memory hybrid fixture runtime was invoked."""

        return self.envelope.field_bool("hybrid_fixture_invoked", False) is True

    @property
    def remote_worker_invoked(self) -> bool:
        """Whether any remote worker was invoked."""

        return self.envelope.field_bool("remote_worker_invoked", False) is True

    @property
    def distributed_runtime_status(self) -> str | None:
        """Return distributed runtime status."""

        return self.envelope.field("distributed_runtime_status")

    @property
    def distributed_worker_blocker_id(self) -> str | None:
        """Return the stable distributed worker blocker id."""

        return self.envelope.field("distributed_worker_blocker_id")

    @property
    def distributed_claim_gate_status(self) -> str | None:
        """Return distributed claim-gate status."""

        return self.envelope.field("distributed_claim_gate_status")

    @property
    def small_result_boundary(self) -> str | None:
        """Return the small-result transfer boundary."""

        return self.envelope.field("small_result_boundary")

    @property
    def query_execution(self) -> bool:
        """Whether query execution was performed."""

        return self.envelope.field_bool("query_execution", False) is True

    @property
    def runtime_execution(self) -> bool:
        """Whether runtime execution was performed."""

        return self.envelope.field_bool("runtime_execution", False) is True

    @property
    def local_execution_performed(self) -> bool:
        """Whether the lifecycle used a certified local execution path."""

        return self.envelope.field_bool("local_execution_performed", False) is True

    @property
    def fallback_attempted(self) -> bool:
        """Whether lifecycle handling attempted fallback execution."""

        return (
            self.envelope.fallback.attempted
            or self.envelope.field_bool("fallback_attempted", False) is True
        )

    @property
    def execution_delegated(self) -> bool:
        """Whether lifecycle handling delegated execution."""

        return self.envelope.field_bool("execution_delegated", False) is True


@dataclass(frozen=True, slots=True)
class RestApiEventStream(_RestApiSurfaceParityMixin):
    """Typed view over the CG-23 live/hybrid event stream contract."""

    envelope: OutputEnvelope

    @property
    def scenario(self) -> str | None:
        """Return the deterministic event-stream scenario."""

        return self.envelope.field("scenario")

    @property
    def event_stream_status(self) -> str | None:
        """Return the event stream status."""

        return self.envelope.field("event_stream_status")

    @property
    def stream_id(self) -> str | None:
        """Return the stream handle."""

        return self.envelope.field("stream_id")

    @property
    def stream_ref(self) -> str | None:
        """Return the stream reference."""

        value = self.envelope.field("stream_ref")
        return None if value in {None, "none"} else value

    @property
    def engine_mode(self) -> str | None:
        """Return the event stream engine-mode posture."""

        return self.envelope.field("engine_mode")

    @property
    def delivery_protocols(self) -> tuple[str, ...]:
        """Return declared event delivery protocols."""

        value = self.envelope.field("delivery_protocols", "") or ""
        return tuple(part.strip() for part in value.split(",") if part.strip())

    @property
    def event_types(self) -> tuple[str, ...]:
        """Return declared event type names."""

        value = self.envelope.field("event_types", "") or ""
        return tuple(part.strip() for part in value.split(",") if part.strip())

    @property
    def certificate_refs(self) -> tuple[str, ...]:
        """Return available event evidence certificate refs."""

        value = (
            self.envelope.field("certificate_ref_summary")
            or self.envelope.field("certificate_refs")
            or ""
        )
        return tuple(part.strip() for part in value.split(",") if part.strip())

    @property
    def asyncapi_contract_path(self) -> str | None:
        """Return the checked-in AsyncAPI contract path."""

        return self.envelope.field("asyncapi_contract_path")

    @property
    def sse_first(self) -> bool:
        """Whether SSE is the default event delivery protocol."""

        return self.envelope.field_bool("sse_first", False) is True

    @property
    def websocket_required(self) -> bool:
        """Whether WebSocket is required for this contract."""

        return self.envelope.field_bool("websocket_required", False) is True

    @property
    def event_count(self) -> int:
        """Return the deterministic event count for the scenario."""

        return self.envelope.field_int("event_count", 0) or 0

    @property
    def workload_certified(self) -> bool:
        """Whether the referenced workload is certified for event streaming."""

        return self.envelope.field_bool("workload_certified", False) is True

    @property
    def production_claim_allowed(self) -> bool:
        """Whether production event-streaming claims are allowed."""

        return self.envelope.field_bool("production_claim_allowed", False) is True

    @property
    def broker_required(self) -> bool:
        """Whether the contract requires a broker."""

        return self.envelope.field_bool("broker_required", False) is True

    @property
    def broker_io(self) -> bool:
        """Whether broker I/O was performed."""

        return self.envelope.field_bool("broker_io", False) is True

    @property
    def object_store_io(self) -> bool:
        """Whether object-store I/O was performed."""

        return self.envelope.field_bool("object_store_io", False) is True

    @property
    def fallback_attempted(self) -> bool:
        """Whether event-stream handling attempted fallback execution."""

        return (
            self.envelope.fallback.attempted
            or self.envelope.field_bool("fallback_attempted", False) is True
        )

    @property
    def execution_delegated(self) -> bool:
        """Whether event-stream handling delegated execution."""

        return self.envelope.field_bool("execution_delegated", False) is True


@dataclass(frozen=True, slots=True)
class RestApiSecurityGovernance(_RestApiSurfaceParityMixin):
    """Typed view over the CG-23 security/governance/agent API contract."""

    envelope: OutputEnvelope

    @property
    def scenario(self) -> str | None:
        """Return the deterministic security/governance scenario."""

        return self.envelope.field("scenario")

    @property
    def governance_status(self) -> str | None:
        """Return the governance status."""

        return self.envelope.field("governance_status")

    @property
    def auth_postures(self) -> tuple[str, ...]:
        """Return declared auth posture entries."""

        value = self.envelope.field("auth_postures", "") or ""
        return tuple(part.strip() for part in value.split(",") if part.strip())

    @property
    def api_scopes(self) -> tuple[str, ...]:
        """Return API scope posture entries."""

        value = self.envelope.field("api_scopes", "") or ""
        return tuple(part.strip() for part in value.split(",") if part.strip())

    @property
    def mcp_tools(self) -> tuple[str, ...]:
        """Return MCP tool posture entries."""

        value = self.envelope.field("mcp_tools", "") or ""
        return tuple(part.strip() for part in value.split(",") if part.strip())

    @property
    def evidence_model_signals(self) -> tuple[str, ...]:
        """Return unified evidence-model signal names."""

        value = self.envelope.field("evidence_model_signals", "") or ""
        return tuple(part.strip() for part in value.split(",") if part.strip())

    @property
    def credential_references_only(self) -> bool:
        """Whether credentials stay as references."""

        return self.envelope.field_bool("credential_references_only", False) is True

    @property
    def secrets_redacted(self) -> bool:
        """Whether secret material is redacted from output."""

        return self.envelope.field_bool("secrets_redacted", False) is True

    @property
    def raw_secret_values_present(self) -> bool:
        """Whether raw secret values were emitted."""

        return self.envelope.field_bool("raw_secret_values_present", False) is True

    @property
    def destructive_policy_required(self) -> bool:
        """Whether destructive operations require an explicit policy."""

        return self.envelope.field_bool("destructive_policy_required", False) is True

    @property
    def destructive_policy_present(self) -> bool:
        """Whether an explicit destructive-operation policy was present."""

        return self.envelope.field_bool("destructive_policy_present", False) is True

    @property
    def destructive_operations_allowed(self) -> bool:
        """Whether destructive operations are allowed."""

        return self.envelope.field_bool("destructive_operations_allowed", False) is True

    @property
    def mcp_dry_run_default(self) -> bool:
        """Whether MCP tools default to dry-run-safe behavior."""

        return self.envelope.field_bool("mcp_dry_run_default", False) is True

    @property
    def mcp_effectful_tools_allowed(self) -> bool:
        """Whether effectful MCP tools are allowed by default."""

        return self.envelope.field_bool("mcp_effectful_tools_allowed", False) is True

    @property
    def mcp_discovery_side_effect_free(self) -> bool:
        """Whether MCP discovery is side-effect-free."""

        return self.envelope.field_bool("mcp_discovery_side_effect_free", False) is True

    @property
    def opentelemetry_exporter_enabled(self) -> bool:
        """Whether OpenTelemetry export was enabled."""

        return self.envelope.field_bool("opentelemetry_exporter_enabled", False) is True

    @property
    def openlineage_facets_mapped(self) -> bool:
        """Whether OpenLineage facets are represented in the evidence model."""

        return self.envelope.field_bool("openlineage_facets_mapped", False) is True

    @property
    def problem_details_mapped(self) -> bool:
        """Whether problem-details errors are represented in the evidence model."""

        return self.envelope.field_bool("problem_details_mapped", False) is True

    @property
    def cloudevents_mapped(self) -> bool:
        """Whether CloudEvents are represented in the evidence model."""

        return self.envelope.field_bool("cloudevents_mapped", False) is True

    @property
    def certificate_refs_mapped(self) -> bool:
        """Whether certificate refs are represented in the evidence model."""

        return self.envelope.field_bool("certificate_refs_mapped", False) is True

    @property
    def credential_resolution(self) -> bool:
        """Whether credentials were resolved."""

        return self.envelope.field_bool("credential_resolution", False) is True

    @property
    def secret_resolution(self) -> bool:
        """Whether secret material was resolved."""

        return self.envelope.field_bool("secret_resolution", False) is True

    @property
    def fallback_attempted(self) -> bool:
        """Whether fallback execution was attempted."""

        return (
            self.envelope.fallback.attempted
            or self.envelope.field_bool("fallback_attempted", False) is True
        )

    @property
    def execution_delegated(self) -> bool:
        """Whether security/governance handling delegated execution."""

        return self.envelope.field_bool("execution_delegated", False) is True


@dataclass(frozen=True, slots=True)
class RestApiDataPlane(_RestApiSurfaceParityMixin):
    """Typed view over the CG-23 data-plane and standards boundary contract."""

    envelope: OutputEnvelope

    @property
    def scenario(self) -> str | None:
        """Return the deterministic data-plane scenario."""

        return self.envelope.field("scenario")

    @property
    def data_plane_status(self) -> str | None:
        """Return the data-plane status."""

        return self.envelope.field("data_plane_status")

    @property
    def transfer_modes(self) -> tuple[str, ...]:
        """Return result transfer mode entries."""

        value = self.envelope.field("transfer_modes", "") or ""
        return tuple(part.strip() for part in value.split(",") if part.strip())

    @property
    def standards_names(self) -> tuple[str, ...]:
        """Return classified standards names."""

        value = self.envelope.field("standards_names", "") or ""
        return tuple(part.strip() for part in value.split(",") if part.strip())

    @property
    def preferred_large_payload_modes(self) -> tuple[str, ...]:
        """Return preferred large-payload result policies."""

        value = self.envelope.field("preferred_large_payload_modes", "") or ""
        return tuple(part.strip() for part in value.split(",") if part.strip())

    @property
    def large_payload_threshold_bytes(self) -> int:
        """Return the large-payload threshold."""

        return self.envelope.field_int("large_payload_threshold_bytes", 0) or 0

    @property
    def rest_control_plane_sufficient_for_local_use(self) -> bool:
        """Whether REST remains sufficient for local use."""

        return (
            self.envelope.field_bool("rest_control_plane_sufficient_for_local_use", False)
            is True
        )

    @property
    def flight_adbc_required_for_basic_local_use(self) -> bool:
        """Whether Flight/ADBC is required for basic local use."""

        return (
            self.envelope.field_bool("flight_adbc_required_for_basic_local_use", False)
            is True
        )

    @property
    def flight_ticket_requested(self) -> bool:
        """Whether a Flight ticket was requested."""

        return self.envelope.field_bool("flight_ticket_requested", False) is True

    @property
    def flight_ticket_supported(self) -> bool:
        """Whether Flight ticket delivery is currently supported."""

        return self.envelope.field_bool("flight_ticket_supported", False) is True

    @property
    def adbc_endpoint_requested(self) -> bool:
        """Whether an ADBC endpoint was requested."""

        return self.envelope.field_bool("adbc_endpoint_requested", False) is True

    @property
    def adbc_endpoint_supported(self) -> bool:
        """Whether ADBC endpoint delivery is currently supported."""

        return self.envelope.field_bool("adbc_endpoint_supported", False) is True

    @property
    def decoded_columnar_boundary_declared(self) -> bool:
        """Whether decoded-columnar boundaries are explicitly declared."""

        return self.envelope.field_bool("decoded_columnar_boundary_declared", False) is True

    @property
    def materialization_declared(self) -> bool:
        """Whether transfer materialization is declared."""

        return self.envelope.field_bool("materialization_declared", False) is True

    @property
    def result_policy_declared(self) -> bool:
        """Whether result policy is declared."""

        return self.envelope.field_bool("result_policy_declared", False) is True

    @property
    def standards_matrix_count(self) -> int:
        """Return the standards matrix row count."""

        return self.envelope.field_int("standards_matrix_count", 0) or 0

    @property
    def flight_server_started(self) -> bool:
        """Whether a Flight server was started."""

        return self.envelope.field_bool("flight_server_started", False) is True

    @property
    def adbc_endpoint_opened(self) -> bool:
        """Whether an ADBC endpoint was opened."""

        return self.envelope.field_bool("adbc_endpoint_opened", False) is True

    @property
    def broker_io(self) -> bool:
        """Whether broker I/O was performed."""

        return self.envelope.field_bool("broker_io", False) is True

    @property
    def object_store_io(self) -> bool:
        """Whether object-store I/O was performed."""

        return self.envelope.field_bool("object_store_io", False) is True

    @property
    def catalog_probe(self) -> bool:
        """Whether catalog probing was performed."""

        return self.envelope.field_bool("catalog_probe", False) is True

    @property
    def fallback_attempted(self) -> bool:
        """Whether fallback execution was attempted."""

        return (
            self.envelope.fallback.attempted
            or self.envelope.field_bool("fallback_attempted", False) is True
        )

    @property
    def execution_delegated(self) -> bool:
        """Whether data-plane handling delegated execution."""

        return self.envelope.field_bool("execution_delegated", False) is True
