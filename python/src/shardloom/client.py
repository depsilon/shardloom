"""Subprocess client for ShardLoom's CLI JSON protocol."""

from __future__ import annotations

import json
import os
import re
import subprocess
import threading
from pathlib import Path
from typing import TYPE_CHECKING as _TYPE_CHECKING
from typing import Any, Mapping, Sequence, Union

from . import _client_reports as _reports
from ._exports import DeferredMethod as _DeferredMethod, deferred_exports as _deferred_exports
from ._client_fields import (
    ABSENT_REFERENCE_VALUES,
    BLOCKER_FIELDS,
    LOCAL_VORTEX_CERTIFIED_FIELDS,
    LOCAL_VORTEX_FALLBACK_ATTEMPTED_FIELDS,
    NO_WRITE_FALSE_FIELDS,
    REPORT_ONLY_EXECUTION_VALUES,
    _csv_values,
    _envelope_external_engine_invoked,
    _required_field,
)
from ._compat import dataclass
from ._version import __version__
from .errors import (
    ShardLoomBinaryNotFoundError,
    ShardLoomCommandError,
    ShardLoomProtocolError,
    ShardLoomTimeoutError,
)
from . import models as _models
from .models import Diagnostic, OutputEnvelope
from .execution_resources import (
    ExecutionResourceLimits, ExecutionResources, _LocalRequest, local_declaration,
    local_resources, resource_command_args,
)

CommandPart = Union[str, os.PathLike[str]]
Binary = Union[CommandPart, Sequence[CommandPart]]
FanoutOutputs = Union[Mapping[str, CommandPart], Sequence[tuple[str, CommandPart]]]
DEFAULT_PROFILE_ORDER = ("release", "debug")
ETL_INPUT_FORMATS = frozenset(
    {"csv", "tsv", "jsonl", "ndjson", "parquet", "arrow-ipc", "arrow_ipc", "avro", "orc", "vortex"}
)
DECIMAL_CAST_TYPED_DECIMAL_OUTPUT_BOUNDARY = (
    "jsonl_exact_decimal_string_csv_exact_decimal_text_"
    "parquet_arrow_avro_vortex_typed_decimal_orc_blocked"
)
COMPLEX_PROJECTION_TYPED_NESTED_OUTPUT_BOUNDARY = (
    "typed_nested_compatibility_sink_with_result_jsonl_evidence"
)
ENV_BINARY = "SHARDLOOM_BIN"
ENV_REPO_ROOT = "SHARDLOOM_REPO_ROOT"
ENV_PROFILE_ORDER = "SHARDLOOM_PROFILE_ORDER"
ENV_TIMEOUT_SECONDS = "SHARDLOOM_TIMEOUT_SECONDS"
ENV_PERSISTENT_WORKER = "SHARDLOOM_PERSISTENT_WORKER"
BUNDLED_CLI_RESOURCE_DIR = "bin"
DEFAULT_COMPATIBILITY_SOURCE_SMOKE_INPUTS = (
    ("csv", "examples/local/fact.csv"),
    ("jsonl", "examples/local/events.jsonl"),
    ("parquet", "examples/local/fact.parquet"),
    ("arrow_ipc", "examples/local/fact.arrow"),
)
DEFAULT_WORKFLOW_READINESS_TARGET_URI = "file://tmp/shardloom-output-readiness/out.vortex"
DEFAULT_WORKFLOW_READINESS_COMPATIBILITY_TARGET_URI = (
    "file://tmp/shardloom-output-readiness/out.parquet"
)
DEFAULT_WORKFLOW_READINESS_WORKSPACE = "target/shardloom-output-readiness-stage"
DEFAULT_WORKFLOW_READINESS_REMOTE_SOURCES = (
    ("s3_parquet", "s3://bucket/data.parquet"),
    ("gcs_parquet", "gs://bucket/data.parquet"),
    ("azure_parquet", "abfs://container/data.parquet"),
    ("http_parquet", "https://example.invalid/data.parquet"),
)
DEFAULT_VORTEX_WRITE_INTENT_SIGNALS = (
    "native-vortex-target",
    "schema-known",
    "schema-compatible",
    "delete-semantics-known",
    "tombstone-semantics-known",
    "commit-protocol-available",
    "staged-output-required",
)
DEFAULT_VORTEX_OUTPUT_PAYLOAD_SIGNALS = (
    "write-intent-ready",
    "staged-output-ready",
    "finalized-manifest-ready",
    "payload-content-available",
    "local-workspace",
    "feature-gate-enabled",
)
DEFAULT_VORTEX_STAGED_MANIFEST_SIGNALS = (
    "draft-ready",
    "workspace-known",
    "marker-written",
    "local-workspace",
)
DEFAULT_VORTEX_COMMIT_MARKER_SIGNALS = (
    "commit-protocol-ready",
    "manifest-finalization-available",
    "local-workspace",
    "feature-gate-enabled",
)
DEFAULT_VORTEX_COMMIT_INTENT_SIGNALS = (
    "commit-requested",
    "staged-manifest-draft-written",
    "manifest-finalization-available",
    "commit-protocol-available",
    "schema-known",
    "schema-compatible",
    "delete-semantics-known",
    "tombstone-semantics-known",
    "recovery-ready",
    "retry-gate-open",
    "cancellation-gate-open",
    "feature-gate-enabled",
)
DEFAULT_VORTEX_COMMIT_PROTOCOL_SIGNALS = (
    "commit-intent-ready",
    "draft-manifest-ready",
    "manifest-finalization-available",
    "commit-marker-available",
    "recovery-ready",
    "feature-gate-enabled",
)
DEFAULT_VORTEX_LOCAL_COMMIT_RECOVERY_SIGNALS = (
    "rollback-requested",
    "committed-manifest-written",
    "local-workspace",
    "cleanup-allowed",
)
_URI_WITH_AUTHORITY_RE = re.compile(
    r"(?P<scheme>[A-Za-z][A-Za-z0-9+.-]*)://(?P<body>[^\s'\"<>)\],;]+)"
)
_MAX_COMMAND_PART_REDACTION_CHARS = 16_384


class _BoundCommand(tuple):
    """Immutable helper arguments, bound to the client that validated them."""

    def __new__(cls, client, args):
        command = super().__new__(cls, args)
        command.client = client
        return command


class _ShardLoomWorkerStartupError(RuntimeError):
    """Private signal for falling back before a request reaches the worker."""


def _env_truthy(value: str) -> bool:
    return value.strip().lower() not in {"", "0", "false", "no", "off", "disabled"}


@dataclass(frozen=True, slots=True)
class PublicWorkflowRoute:
    """Typed view over the side-effect-free public workflow route envelope."""

    envelope: OutputEnvelope

    @property
    def schema_version(self) -> str:
        """Return the public workflow route schema version."""

        return _required_field(self.envelope, "public_workflow_route_schema_version")

    @property
    def route_id(self) -> str:
        """Return the resolved public route identifier."""

        return _required_field(self.envelope, "route_id")

    @property
    def route_status(self) -> str:
        """Return the route admission status."""

        return _required_field(self.envelope, "route_status")

    @property
    def resolved_internal_command(self) -> str:
        """Return the internal ShardLoom command selected for admitted execution."""

        return _required_field(self.envelope, "resolved_internal_command")

    @property
    def surface(self) -> str:
        """Return the public surface that requested the route."""

        return _required_field(self.envelope, "surface")

    @property
    def start_state(self) -> str:
        """Return the declared route start state."""

        return _required_field(self.envelope, "start_state")

    @property
    def vortex_normalization_point(self) -> str:
        """Return the route's Vortex normalization boundary."""

        return _required_field(self.envelope, "vortex_normalization_point")

    @property
    def execution_mode(self) -> str:
        """Return the internal execution mode selected by the route."""

        return _required_field(self.envelope, "execution_mode")

    @property
    def preparation_included(self) -> bool:
        """Whether compatibility preparation is part of the route."""

        return self.envelope.field_bool("preparation_included", False) is True

    @property
    def query_timing_starts_after_preparation(self) -> bool:
        """Whether query timing starts after preparation for this route."""

        return (
            self.envelope.field_bool("query_timing_starts_after_preparation", False)
            is True
        )

    @property
    def fanout_output_count(self) -> int:
        """Return the number of fanout outputs declared on the route."""

        return self.envelope.field_int("fanout_output_count", 0) or 0

    @property
    def fanout_outputs(self) -> tuple[str, ...]:
        """Return declared fanout targets as ``format=path`` entries."""

        value = self.envelope.field("fanout_outputs")
        return () if value in {None, "", "none"} else tuple(value.split(";"))

    @property
    def vortex_primitive(self) -> str | None:
        """Return the declared native Vortex primitive payload, if present."""

        value = self.envelope.field("vortex_primitive")
        return None if value in {None, "", "none"} else value

    @property
    def vortex_predicate(self) -> str | None:
        """Return the declared native Vortex predicate payload, if present."""

        value = self.envelope.field("vortex_predicate")
        return None if value in {None, "", "none"} else value

    @property
    def vortex_columns(self) -> tuple[str, ...]:
        """Return declared native Vortex projection columns."""

        value = self.envelope.field("vortex_columns")
        return () if value in {None, "", "none"} else _csv_values(value)

    @property
    def fallback_attempted(self) -> bool:
        """Whether the route inspection attempted fallback execution."""

        return self.envelope.field_bool("fallback_attempted", False) is True

    @property
    def external_engine_invoked(self) -> bool:
        """Whether the route inspection invoked an external engine."""

        return _envelope_external_engine_invoked(self.envelope)

    @property
    def blocker_id(self) -> str | None:
        """Return the deterministic blocker ID when the route is blocked."""

        value = self.envelope.field("blocker_id")
        if value in {None, "", "none"}:
            return None
        return value

    @property
    def activation_summary(self) -> _models.RuntimeActivationSummary:
        """Return compact runtime activation evidence for this route inspection."""

        return self.envelope.activation_summary

    @property
    def side_effect_free(self) -> bool:
        """Whether the route command reports side-effect-free planning."""

        return self.envelope.field_bool("route_side_effect_free", False) is True

    def as_dict(self) -> dict[str, Any]:
        """Return a compact dictionary for notebooks and simple integrations."""

        return {
            "schema_version": self.schema_version,
            "route_id": self.route_id,
            "route_status": self.route_status,
            "resolved_internal_command": self.resolved_internal_command,
            "surface": self.surface,
            "start_state": self.start_state,
            "vortex_normalization_point": self.vortex_normalization_point,
            "execution_mode": self.execution_mode,
            "preparation_included": self.preparation_included,
            "query_timing_starts_after_preparation": self.query_timing_starts_after_preparation,
            "fanout_output_count": self.fanout_output_count,
            "fanout_outputs": self.fanout_outputs,
            "vortex_primitive": self.vortex_primitive,
            "vortex_predicate": self.vortex_predicate,
            "vortex_columns": self.vortex_columns,
            "fallback_attempted": self.fallback_attempted,
            "external_engine_invoked": self.external_engine_invoked,
            "blocker_id": self.blocker_id,
            "side_effect_free": self.side_effect_free,
            "activation_summary": self.activation_summary.as_dict(),
        }


@dataclass(frozen=True, slots=True)
class PublicWorkflowExecution:
    """Typed view over a public workflow run/prepare envelope with attached route metadata."""

    envelope: OutputEnvelope

    @property
    def schema_version(self) -> str:
        """Return the public workflow facade schema version."""

        return _required_field(self.envelope, "public_workflow_facade_schema_version")

    @property
    def facade_command(self) -> str:
        """Return the high-level facade command that emitted the envelope."""

        return _required_field(self.envelope, "public_workflow_facade_command")

    @property
    def route_attached(self) -> bool:
        """Whether a public route envelope was attached to this execution."""

        return self.envelope.field_bool("public_workflow_route_attached", False) is True

    @property
    def route_id(self) -> str:
        """Return the public route identifier attached to execution."""

        return _required_field(self.envelope, "public_workflow_route_id")

    @property
    def route_status(self) -> str:
        """Return the attached route admission status."""

        return _required_field(self.envelope, "public_workflow_route_status")

    @property
    def resolved_internal_command(self) -> str:
        """Return the internal command selected by the route."""

        return _required_field(self.envelope, "public_workflow_resolved_internal_command")

    @property
    def vortex_normalization_point(self) -> str:
        """Return the attached Vortex normalization boundary."""

        return _required_field(self.envelope, "public_workflow_vortex_normalization_point")

    @property
    def execution_mode(self) -> str:
        """Return the attached execution mode."""

        return _required_field(self.envelope, "public_workflow_execution_mode")

    @property
    def runtime_execution(self) -> bool:
        """Whether the emitted envelope reports runtime execution."""

        return self.envelope.field_bool("runtime_execution", False) is True

    @property
    def preparation_included(self) -> bool:
        """Whether route preparation is part of this facade request."""

        return (
            self.envelope.field_bool("public_workflow_preparation_included", False)
            is True
        )

    @property
    def fanout_output_count(self) -> int:
        """Return the number of fanout outputs declared on the public workflow."""

        return self.envelope.field_int("public_workflow_fanout_output_count", 0) or 0

    @property
    def fanout_outputs(self) -> tuple[str, ...]:
        """Return declared public workflow fanout targets as ``format=path`` entries."""

        value = self.envelope.field("public_workflow_fanout_outputs")
        return () if value in {None, "", "none"} else tuple(value.split(";"))

    @property
    def vortex_primitive(self) -> str | None:
        """Return the declared public native Vortex primitive payload."""

        value = self.envelope.field("public_workflow_vortex_primitive")
        return None if value in {None, "", "none"} else value

    @property
    def vortex_predicate(self) -> str | None:
        """Return the declared public native Vortex predicate payload."""

        value = self.envelope.field("public_workflow_vortex_predicate")
        return None if value in {None, "", "none"} else value

    @property
    def vortex_columns(self) -> tuple[str, ...]:
        """Return declared public native Vortex projection columns."""

        value = self.envelope.field("public_workflow_vortex_columns")
        return () if value in {None, "", "none"} else _csv_values(value)

    @property
    def fallback_attempted(self) -> bool:
        """Whether fallback execution was attempted."""

        return self.envelope.field_bool("fallback_attempted", False) is True

    @property
    def external_engine_invoked(self) -> bool:
        """Whether an external engine was invoked."""

        return _envelope_external_engine_invoked(self.envelope)

    @property
    def public_workflow_fallback_attempted(self) -> bool:
        """Whether the attached public route reports fallback attempted."""

        return (
            self.envelope.field_bool("public_workflow_fallback_attempted", False)
            is True
        )

    @property
    def public_workflow_external_engine_invoked(self) -> bool:
        """Whether the attached public route reports external engine invocation."""

        return (
            self.envelope.field_bool("public_workflow_external_engine_invoked", False)
            is True
        )

    @property
    def blocker_id(self) -> str | None:
        """Return the attached route blocker ID when blocked."""

        value = self.envelope.field("public_workflow_blocker_id")
        if value in {None, "", "none"}:
            return None
        return value

    @property
    def activation_summary(self) -> _models.RuntimeActivationSummary:
        """Return compact runtime activation evidence for this public workflow."""

        return self.envelope.activation_summary

    def as_dict(self) -> dict[str, Any]:
        """Return a compact dictionary for notebooks and simple integrations."""

        return {
            "schema_version": self.schema_version,
            "facade_command": self.facade_command,
            "route_attached": self.route_attached,
            "route_id": self.route_id,
            "route_status": self.route_status,
            "resolved_internal_command": self.resolved_internal_command,
            "vortex_normalization_point": self.vortex_normalization_point,
            "execution_mode": self.execution_mode,
            "runtime_execution": self.runtime_execution,
            "preparation_included": self.preparation_included,
            "fanout_output_count": self.fanout_output_count,
            "fanout_outputs": self.fanout_outputs,
            "vortex_primitive": self.vortex_primitive,
            "vortex_predicate": self.vortex_predicate,
            "vortex_columns": self.vortex_columns,
            "fallback_attempted": self.fallback_attempted,
            "external_engine_invoked": self.external_engine_invoked,
            "public_workflow_fallback_attempted": self.public_workflow_fallback_attempted,
            "public_workflow_external_engine_invoked": (
                self.public_workflow_external_engine_invoked
            ),
            "blocker_id": self.blocker_id,
            "activation_summary": self.activation_summary.as_dict(),
        }


if _TYPE_CHECKING:
    from ._client_commands import ClientCommands as _ClientCommands
else:
    class _ClientCommands:
        """Expose the typed command methods without compiling them at startup."""

        __slots__ = ()

        status = _DeferredMethod("_client_commands", "ClientCommands")
        doctor = _DeferredMethod("_client_commands", "ClientCommands")
        support_bundle = _DeferredMethod("_client_commands", "ClientCommands")
        runs_today = _DeferredMethod("_client_commands", "ClientCommands")
        command_metadata = _DeferredMethod("_client_commands", "ClientCommands")
        api_compat_plan = _DeferredMethod("_client_commands", "ClientCommands")
        rest_api_contract_plan = _DeferredMethod("_client_commands", "ClientCommands")
        serve_discovery_contract = _DeferredMethod("_client_commands", "ClientCommands")
        rest_api_plan_preview = _DeferredMethod("_client_commands", "ClientCommands")
        rest_api_local_lifecycle = _DeferredMethod("_client_commands", "ClientCommands")
        rest_api_event_stream = _DeferredMethod("_client_commands", "ClientCommands")
        rest_api_security_governance = _DeferredMethod("_client_commands", "ClientCommands")
        rest_api_data_plane = _DeferredMethod("_client_commands", "ClientCommands")
        python_wrapper_plan = _DeferredMethod("_client_commands", "ClientCommands")
        capabilities = _DeferredMethod("_client_commands", "ClientCommands")
        engine_selection_plan = _DeferredMethod("_client_commands", "ClientCommands")
        engine_capability_matrix = _DeferredMethod("_client_commands", "ClientCommands")
        workload_certification_dossier = _DeferredMethod("_client_commands", "ClientCommands")
        claim_gate_closeout = _DeferredMethod("_client_commands", "ClientCommands")
        compute_capability_matrix = _DeferredMethod("_client_commands", "ClientCommands")
        semantic_conformance_suite = _DeferredMethod("_client_commands", "ClientCommands")
        live_change_contract_plan = _DeferredMethod("_client_commands", "ClientCommands")
        live_fixture_run = _DeferredMethod("_client_commands", "ClientCommands")
        hybrid_overlay_run = _DeferredMethod("_client_commands", "ClientCommands")
        live_hybrid_state_transition_smoke = _DeferredMethod("_client_commands", "ClientCommands")
        live_hybrid_durable_checkpoint_smoke = _DeferredMethod("_client_commands", "ClientCommands")
        distributed_local_fixture_run = _DeferredMethod("_client_commands", "ClientCommands")
        explain = _DeferredMethod("_client_commands", "ClientCommands")
        optimizer_plan = _DeferredMethod("_client_commands", "ClientCommands")
        session_cache_smoke = _DeferredMethod("_client_commands", "ClientCommands")
        estimate = _DeferredMethod("_client_commands", "ClientCommands")
        workflow_unsupported_plan = _DeferredMethod("_client_commands", "ClientCommands")
        vortex_prepare = _DeferredMethod("_client_commands", "ClientCommands")
        execution_certificate_plan = _DeferredMethod("_client_commands", "ClientCommands")
        native_io_envelope_plan = _DeferredMethod("_client_commands", "ClientCommands")
        vortex_run = _DeferredMethod("_client_commands", "ClientCommands")
        vortex_count = _DeferredMethod("_client_commands", "ClientCommands")
        vortex_count_where = _DeferredMethod("_client_commands", "ClientCommands")
        vortex_filter = _DeferredMethod("_client_commands", "ClientCommands")
        vortex_project = _DeferredMethod("_client_commands", "ClientCommands")
        vortex_filter_project = _DeferredMethod("_client_commands", "ClientCommands")
        local_vortex_primitive_smoke = _DeferredMethod("_client_commands", "ClientCommands")
        dynamic_work_shaping_plan = _DeferredMethod("_client_commands", "ClientCommands")
        sizing_feedback_plan = _DeferredMethod("_client_commands", "ClientCommands")
        benchmark_plan = _DeferredMethod("_client_commands", "ClientCommands")
        benchmark_constitution = _DeferredMethod("_client_commands", "ClientCommands")
        benchmark_claim_evidence_plan = _DeferredMethod("_client_commands", "ClientCommands")
        world_class_sufficiency_plan = _DeferredMethod("_client_commands", "ClientCommands")
        translation_plan = _DeferredMethod("_client_commands", "ClientCommands")
        plan_import = _DeferredMethod("_client_commands", "ClientCommands")
        plan_export = _DeferredMethod("_client_commands", "ClientCommands")
        vortex_output_plan = _DeferredMethod("_client_commands", "ClientCommands")
        vortex_write_intent_plan = _DeferredMethod("_client_commands", "ClientCommands")
        vortex_output_payload_plan = _DeferredMethod("_client_commands", "ClientCommands")
        vortex_staged_manifest_file_plan = _DeferredMethod("_client_commands", "ClientCommands")
        vortex_commit_marker_plan = _DeferredMethod("_client_commands", "ClientCommands")
        vortex_commit_intent_plan = _DeferredMethod("_client_commands", "ClientCommands")
        vortex_commit_protocol_plan = _DeferredMethod("_client_commands", "ClientCommands")
        vortex_local_commit_recovery_plan = _DeferredMethod("_client_commands", "ClientCommands")
        table_compat_plan = _DeferredMethod("_client_commands", "ClientCommands")
        table_intelligence_plan = _DeferredMethod("_client_commands", "ClientCommands")
        layout_health_plan = _DeferredMethod("_client_commands", "ClientCommands")
        compaction_plan = _DeferredMethod("_client_commands", "ClientCommands")
        catalog_metadata_gate = _DeferredMethod("_client_commands", "ClientCommands")
        local_table_metadata_read_smoke = _DeferredMethod("_client_commands", "ClientCommands")
        object_store_runtime_gate = _DeferredMethod("_client_commands", "ClientCommands")
        object_store_request_plan = _DeferredMethod("_client_commands", "ClientCommands")
        object_store_range_plan = _DeferredMethod("_client_commands", "ClientCommands")
        object_store_coalesce_plan = _DeferredMethod("_client_commands", "ClientCommands")
        object_store_schedule_plan = _DeferredMethod("_client_commands", "ClientCommands")
        object_store_checkpoint_retry_plan = _DeferredMethod("_client_commands", "ClientCommands")
        object_store_commit_plan = _DeferredMethod("_client_commands", "ClientCommands")
        object_store_read_smoke = _DeferredMethod("_client_commands", "ClientCommands")
        object_store_partition_discovery_smoke = _DeferredMethod("_client_commands", "ClientCommands")
        object_store_write_smoke = _DeferredMethod("_client_commands", "ClientCommands")
        local_table_append_commit_rehearsal_smoke = _DeferredMethod("_client_commands", "ClientCommands")
        object_store_write_recovery_smoke = _DeferredMethod("_client_commands", "ClientCommands")
        local_table_commit_recovery_smoke = _DeferredMethod("_client_commands", "ClientCommands")
        correctness_plan = _DeferredMethod("_client_commands", "ClientCommands")
        workflow_readiness_smoke = _DeferredMethod("_client_commands", "ClientCommands")
        input_adapters = _DeferredMethod("_client_commands", "ClientCommands")
        extension_registry = _DeferredMethod("_client_commands", "ClientCommands")
        extension_inspect = _DeferredMethod("_client_commands", "ClientCommands")
        udf_runtime_plan = _DeferredMethod("_client_commands", "ClientCommands")
        udf_registry = _DeferredMethod("_client_commands", "ClientCommands")
        udf_local_scalar_fixture_smoke = _DeferredMethod("_client_commands", "ClientCommands")
        embedding_vector_local_fixture_smoke = _DeferredMethod("_client_commands", "ClientCommands")
        sqlite_local_import_export_smoke = _DeferredMethod("_client_commands", "ClientCommands")
        input_plan = _DeferredMethod("_client_commands", "ClientCommands")
        compatibility_source_smoke = _DeferredMethod("_client_commands", "ClientCommands")
        vortex_input_plan = _DeferredMethod("_client_commands", "ClientCommands")
        vortex_read_plan = _DeferredMethod("_client_commands", "ClientCommands")
        smoke_check = _DeferredMethod("_client_commands", "ClientCommands")


class ShardLoomClient(_ClientCommands):
    """Thin client that invokes the ShardLoom CLI with `--format json`.

    The client does not inspect datasets, probe catalogs, load external engines,
    or provide fallback execution. It only runs explicit CLI commands requested
    by the caller and parses the resulting JSON envelope.
    """

    def __init__(
        self,
        binary: Binary | None = None,
        *,
        env: Mapping[str, str] | None = None,
        cwd: str | os.PathLike[str] | None = None,
        repo_root: str | os.PathLike[str] | None = None,
        profile_order: Sequence[str] = DEFAULT_PROFILE_ORDER,
        timeout: float | None = None,
        use_persistent_worker: bool | None = None,
        transport: str = "subprocess",
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        resource_limits: ExecutionResourceLimits | None = None,
        float_policy: str = "strict",
        recursion_limit: int = 1000,
    ) -> None:
        from ._native_backend import normalize_float_policy, normalize_recursion_limit, normalize_transport, validate_timeout
        self._float_policy = normalize_float_policy(float_policy)
        self._recursion_limit = normalize_recursion_limit(recursion_limit)
        self._transport = normalize_transport(transport)
        if self._transport == "native" and use_persistent_worker is True:
            raise ValueError("a persistent subprocess worker cannot use transport='native'")
        self._native_backend = None
        self._native_backend_lock = threading.Lock()
        self._native_closed = False
        self._resources = local_declaration(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, limits=resource_limits,
        )
        self._resource_limits = self._resources.limits if self._resources is not None else resource_limits
        self._binary = binary
        self._env = dict(env) if env is not None else None
        self._cwd = Path(cwd) if cwd is not None else None
        self._repo_root = Path(repo_root) if repo_root is not None else None
        self._profile_order = tuple(profile_order)
        self._timeout = validate_timeout(timeout) if self._transport == "native" else timeout
        self._resolved_binary_cache: Binary | None = None
        self._use_persistent_worker = use_persistent_worker
        self._worker_process: subprocess.Popen[str] | None = None
        self._worker_stdout_buffer = b""
        self._worker_disabled = False
        self._worker_lock = threading.Lock()
        self._active_processes: set[subprocess.Popen] = set()
        self._cancelled_processes: set[subprocess.Popen] = set()
        import weakref
        self._batch_streams = weakref.WeakSet()

    @property
    def resources(self) -> ExecutionResources | _LocalRequest | None:
        """Return configured values. Omitted fields stay unset until local execution."""

        return self._resources

    @property
    def resource_limits(self) -> ExecutionResourceLimits | None:
        """Return explicit ceilings, including when no job grant is configured."""

        return self._resource_limits

    @property
    def float_policy(self) -> str:
        """Return this client's immutable floating semantics policy."""

        return self._float_policy

    @property
    def recursion_limit(self) -> int:
        """Return this client's immutable recursive-term evaluation bound."""
        return self._recursion_limit

    @property
    def transport(self) -> str:
        """Return the explicitly selected execution transport."""

        return self._transport

    @property
    def closed(self) -> bool:
        return self._native_closed

    def _ensure_open(self) -> None:
        from .errors import ShardLoomClosedError
        if self._native_closed:
            raise ShardLoomClosedError()

    def _native_backend_for(self, allocation: ExecutionResources | _LocalRequest | None = None):
        from ._native_backend import NativeBackend
        if self.transport != "native":
            raise ValueError("this operation requires transport='native'")
        if allocation is not None:
            local_resources(
                resources=allocation, inherited=self.resources, limits=self.resource_limits,
            )
        with self._native_backend_lock:
            self._ensure_open()
            if self._native_backend is None:
                self._native_backend = NativeBackend(
                    self.resources, self.resource_limits, self._timeout,
                    float_policy=self.float_policy,
                    recursion_limit=self.recursion_limit,
                )
            return self._native_backend

    @classmethod
    def from_repo(
        cls,
        repo_root: str | os.PathLike[str] | None = None,
        *,
        profile_order: Sequence[str] = DEFAULT_PROFILE_ORDER,
        **kwargs: Any,
    ) -> "ShardLoomClient":
        """Create a client that resolves `target/<profile>/shardloom` lazily.

        This is intended for source-tree development and local ETL testing. It
        does not run commands or probe anything at import time.
        """

        root = Path.cwd() if repo_root is None else Path(repo_root)
        return cls(repo_root=root, profile_order=profile_order, **kwargs)

    @classmethod
    def from_env(
        cls,
        env: Mapping[str, str] | None = None,
        *,
        profile_order: Sequence[str] | None = None,
        **kwargs: object,
    ) -> "ShardLoomClient":
        """Create a client from ShardLoom Python environment variables.

        Supported variables:
        `SHARDLOOM_BIN`, `SHARDLOOM_REPO_ROOT`, `SHARDLOOM_PROFILE_ORDER`, and
        `SHARDLOOM_TIMEOUT_SECONDS`. The method only reads configuration; it
        does not run the CLI or inspect datasets.
        """

        effective_env = dict(os.environ)
        if env is not None:
            effective_env.update(env)
        repo_root = effective_env.get(ENV_REPO_ROOT)
        configured_profile_order = profile_order or _profile_order_from_env(effective_env)
        timeout = kwargs.pop("timeout", _timeout_from_env(effective_env))
        return cls(
            env=effective_env,
            repo_root=repo_root,
            profile_order=configured_profile_order,
            timeout=timeout,
            **kwargs,
        )

    def evidence_schema(
        self, surface: str | None = None, *, check: bool = True
    ) -> _reports.EvidenceSchemaRegistryReport:
        """Return side-effect-free evidence field schema registry metadata."""

        args = ["evidence-schema"]
        if surface is not None:
            args.append(surface)
        return _reports.EvidenceSchemaRegistryReport(self.run(args, check=check))

    def public_workflow_route(
        self,
        surface: str,
        *,
        input_uri: str | os.PathLike[str] | None = None,
        input_format: str | None = None,
        source_schema: Mapping[str, object] | Sequence[tuple[str, object]] | str | None = None,
        source_bindings: Mapping[str, Mapping[str, object]] | None = None,
        sql_statement: str | None = None,
        plan_summary: str | None = None,
        requested_output: str = "collect",
        output_ref: str | os.PathLike[str] | None = None,
        execution_policy: str = "vortex_middle",
        materialization_policy: str = "bounded",
        evidence_level: str = "runtime_smoke",
        bounded: bool | None = None,
        fanout_outputs: FanoutOutputs | None = None,
        native_vortex_operation_family: str | None = None,
        native_vortex_right_input: str | os.PathLike[str] | None = None,
        vortex_primitive: str | None = None,
        vortex_predicate: str | None = None,
        vortex_columns: str | Sequence[str] | None = None,
        vortex_source_order_limit: int | None = None,
        vortex_sample_seed: int | None = None,
        vortex_sample_fraction: float | None = None,
        vortex_sample_replacement: bool = False,
        vortex_sample_weight_column: str | None = None,
        vortex_duplicate_keep: str | None = None,
        vortex_deduplicate_key_columns: str | Sequence[str] | None = None,
        vortex_expression_projection: str | None = None,
        vortex_melt_projection: str | None = None,
        vortex_explode_projection: str | None = None,
        vortex_pivot_projection: str | None = None,
        vortex_rolling_window: str | None = None,
        vortex_sort_rows: str | None = None,
        vortex_aggregate: str | None = None,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = True,
    ) -> PublicWorkflowRoute:
        """Return the side-effect-free public route envelope for a declared workflow."""

        options = dict(locals())
        del options["self"], options["check"]
        args = self._public_workflow_facade_args("route", **options)
        return PublicWorkflowRoute(self.run(args, check=check))

    def public_workflow_run(
        self,
        surface: str,
        *,
        input_uri: str | os.PathLike[str] | None = None,
        input_format: str | None = None,
        source_schema: Mapping[str, object] | Sequence[tuple[str, object]] | str | None = None,
        source_bindings: Mapping[str, Mapping[str, object]] | None = None,
        input_batches: Mapping[str, object] | None = None,
        sql_statement: str | None = None,
        plan_summary: str | None = None,
        requested_output: str = "collect",
        output_ref: str | os.PathLike[str] | None = None,
        execution_policy: str = "vortex_middle",
        materialization_policy: str = "bounded",
        evidence_level: str = "runtime_smoke",
        bounded: bool | None = None,
        allow_overwrite: bool = False,
        fanout_outputs: FanoutOutputs | None = None,
        native_vortex_operation_family: str | None = None,
        native_vortex_right_input: str | os.PathLike[str] | None = None,
        vortex_primitive: str | None = None,
        vortex_predicate: str | None = None,
        vortex_columns: str | Sequence[str] | None = None,
        vortex_source_order_limit: int | None = None,
        vortex_sample_seed: int | None = None,
        vortex_sample_fraction: float | None = None,
        vortex_sample_replacement: bool = False,
        vortex_sample_weight_column: str | None = None,
        vortex_duplicate_keep: str | None = None,
        vortex_deduplicate_key_columns: str | Sequence[str] | None = None,
        vortex_expression_projection: str | None = None,
        vortex_melt_projection: str | None = None,
        vortex_explode_projection: str | None = None,
        vortex_pivot_projection: str | None = None,
        vortex_rolling_window: str | None = None,
        vortex_sort_rows: str | None = None,
        vortex_aggregate: str | None = None,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = True,
        _native_plan: object | None = None,
        _native_frame: object | None = None,
    ) -> PublicWorkflowExecution:
        """Run an admitted public workflow through the shared route facade."""

        request = dict(locals())
        del request["self"]
        if self.transport == "native":
            allocation = local_resources(
                memory_gb=memory_gb, memory_bytes=memory_bytes,
                max_parallelism=max_parallelism, resources=resources,
                inherited=self.resources, limits=self.resource_limits,
            )
            # Both terminal adapters just validated the exact grant with
            # this client. Other callers may still bring an outside grant.
            return self._native_backend_for().execute(request, allocation, check=check)
        for name in ("check", "_native_plan", "_native_frame", "input_batches"):
            del request[name]
        args = self._public_workflow_facade_args("run", **request)
        if input_batches:
            from ._batches import ResultBatchIterator, validate_inputs
            validate_inputs(source_bindings, input_batches)
            with ResultBatchIterator(self, args, inputs=input_batches, stream_results=False, check=check) as batches:
                for _ in batches:
                    raise ShardLoomProtocolError("non-streaming transaction emitted a result batch")
                if batches._terminal_envelope is None:
                    raise ShardLoomProtocolError("native batch transaction omitted its final report")
                return PublicWorkflowExecution(batches._terminal_envelope)
        return PublicWorkflowExecution(self.run(args, check=check))

    def public_workflow_batches(
        self, surface: str, *, batch_rows: int = 2048,
        input_batches: Mapping[str, object] | None = None,
        output_window_bytes: int = 0, **kwargs: Any,
    ):
        """Iterate native result batches; use a context manager for early close."""
        self._ensure_open()
        from ._native_backend import validate_output_window_bytes
        output_window_bytes = validate_output_window_bytes(output_window_bytes)
        if self.transport == "native":
            request = dict(kwargs, surface=surface, input_batches=input_batches)
            if output_window_bytes:
                request["output_window_bytes"] = output_window_bytes
            allocation = local_resources(
                memory_gb=kwargs.get("memory_gb"), memory_bytes=kwargs.get("memory_bytes"),
                max_parallelism=kwargs.get("max_parallelism"), resources=kwargs.get("resources"),
                inherited=self.resources, limits=self.resource_limits,
            )
            iterator = self._native_backend_for().batches(request, allocation, batch_rows)
            with self._native_backend_lock:
                self._ensure_open()
                iterator._client = self
                self._batch_streams.add(iterator)
            return iterator
        if output_window_bytes:
            raise ValueError("output_window_bytes requires transport='native'")
        kwargs.pop("_native_plan", None)
        kwargs.pop("_native_frame", None)
        from ._batches import ResultBatchIterator, validate_inputs
        if kwargs.get("requested_output", "collect") != "collect":
            raise ValueError("incremental result consumption requires collect output")
        kwargs.setdefault("bounded", True)
        args = self._public_workflow_facade_args("run", surface, **kwargs)
        validate_inputs(kwargs.get("source_bindings"), input_batches)
        return ResultBatchIterator(self, args, inputs=input_batches, batch_rows=batch_rows)

    def public_workflow_prepare(
        self,
        surface: str,
        *,
        input_uri: str | os.PathLike[str],
        output_ref: str | os.PathLike[str],
        input_format: str | None = None,
        source_schema: Mapping[str, object] | Sequence[tuple[str, object]] | str | None = None,
        plan_summary: str | None = None,
        evidence_level: str = "runtime_smoke",
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        check: bool = True,
    ) -> PublicWorkflowExecution:
        """Prepare an admitted public workflow input through the shared route facade."""

        args = self._public_workflow_facade_args(
            "prepare",
            surface,
            input_uri=input_uri,
            input_format=input_format,
            source_schema=source_schema,
            plan_summary=plan_summary,
            requested_output="prepare",
            output_ref=output_ref,
            execution_policy="prepare_once",
            materialization_policy="bounded",
            evidence_level=evidence_level,
            bounded=True,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism,
        )
        return PublicWorkflowExecution(self.run(args, check=check))

    def _public_workflow_facade_args(
        self, command: str, surface: str, *, memory_gb: int | None = None,
        memory_bytes: int | None = None, max_parallelism: int | None = None,
        resources: ExecutionResources | None = None, **options,
    ) -> Sequence[CommandPart]:
        from ._workflow_arguments import workflow_arguments

        # A route can be inspected without allocating an execution grant.
        allocate = local_declaration if command == "route" else local_resources
        allocation = allocate(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )
        return _BoundCommand(self, [command, *workflow_arguments(surface, resources=allocation, **options)])

    def binary_command(self) -> tuple[str, ...]:
        """Resolve the CLI binary command without running a ShardLoom command."""

        return tuple(self._binary_parts())

    def run(self, args: Sequence[CommandPart], *, check: bool = True) -> OutputEnvelope:
        """Invoke a ShardLoom CLI command with JSON output enabled."""

        self._ensure_open()
        if any(str(arg) == "--float-policy" or str(arg).startswith("--float-policy=") for arg in args):
            raise ValueError("--float-policy is fixed by the ShardLoomClient configuration")
        bound = isinstance(args, _BoundCommand) and args.client is self
        if not bound and args and (self.resources is not None or self.resource_limits is not None):
            # Raw CLI arguments are opaque here. Keep defaults separate from
            # overrides so the Rust parser can distinguish flags from values.
            command_name = str(args[0])
            if command_name in ("run", "prepare", "vortex-prepare", "vortex-run", "vortex-count",
                                "vortex-file-metadata-open", "vortex-bounded-local-exec") or (
                command_name in ("vortex-count-where", "vortex-project", "vortex-filter", "vortex-filter-project")
                and "--execute-local-primitive" in args
            ):
                declaration = self.resources or local_resources(limits=self.resource_limits)
                args = [*args, "--client-resources", json.dumps(resource_command_args(declaration), separators=(",", ":"))]
        if self.transport == "native":
            command = [str(arg) for arg in args]
            payload = self._native_backend_for().command(command)
            envelope = OutputEnvelope.from_json(json.loads(payload))
            if check and envelope.is_error:
                raise ShardLoomCommandError(("shardloom._native", *command), 2, envelope, "")
            return envelope
        if self._worker_enabled():
            try:
                return self._run_worker(args, check=check)
            except _ShardLoomWorkerStartupError:
                self._worker_disabled = True
                self._close_worker()
                return self._run_subprocess(args, check=check)
        return self._run_subprocess(args, check=check)

    def cancel(self) -> None:
        """Cancel current calls; later calls remain usable.

        Native/batch cancellation is cooperative and producer callbacks must
        return. Ordinary CLI processes are terminated: their active call reports
        that output cleanup cannot be confirmed. Completed results remain valid.
        """

        self._stop_active_work(closing=False)

    def close(self) -> None:
        """Close this client's native session or persistent local CLI worker."""

        self._stop_active_work(closing=True)

    def _stop_active_work(self, *, closing: bool) -> None:
        errors = []
        with self._native_backend_lock:
            if closing:
                self._native_closed = True
            else:
                self._ensure_open()
            if self._native_backend is not None:
                try:
                    if closing:
                        self._native_backend.close()
                    else:
                        self._native_backend.cancel()
                except Exception as error:
                    errors.append(error)
            processes = tuple(self._active_processes)
            self._cancelled_processes.update(processes)
            streams = tuple(self._batch_streams)
            # An active worker's caller owns its pipes and reaping. Closing a
            # TextIOWrapper from here can block behind its reader's lock.
            worker_active = self._worker_process in self._active_processes
        for stream in streams:
            try:
                stream.cancel()
            except Exception as error:
                errors.append(error)
        for process in processes:
            try:
                if process.poll() is None:
                    process.kill()
            except ProcessLookupError:
                pass  # The caller still owns the completed process and reaps it.
            except Exception as error:
                errors.append(error)
        if closing and not worker_active:
            self._close_worker()
        if errors:
            raise errors[0]

    def release_prepared(self) -> None:
        """Discard preparation, retaining this client's sources, results and lifetime."""
        with self._native_backend_lock:
            self._ensure_open()
            if self._native_backend is not None:
                self._native_backend.release_prepared()
        if self.transport == "subprocess":
            with self._worker_lock:
                self._close_worker()

    def _register_process(self, process) -> None:
        with self._native_backend_lock:
            self._ensure_open()
            self._active_processes.add(process)

    def _release_process(self, process) -> None:
        with self._native_backend_lock:
            self._active_processes.discard(process)
            self._cancelled_processes.discard(process)

    def _check_process_cancelled(self, process, command) -> None:
        with self._native_backend_lock:
            cancelled = process in self._cancelled_processes
        if cancelled:
            from .errors import _cancelled_error
            raise _cancelled_error(command, forced=True)

    def __del__(self) -> None:
        try:
            self._close_worker()
        except Exception:
            pass

    def _run_subprocess(
        self, args: Sequence[CommandPart], *, check: bool = True
    ) -> OutputEnvelope:
        from ._client_process import run_subprocess

        return run_subprocess(self, args, check=check)

    def _run_worker(
        self, args: Sequence[CommandPart], *, check: bool = True
    ) -> OutputEnvelope:
        from ._client_process import run_worker

        return run_worker(self, args, check=check)

    def _command(self, args: Sequence[CommandPart]) -> list[str]:
        command = self._binary_parts()
        command.extend(self._command_args(args))
        return command

    def _command_args(self, args: Sequence[CommandPart]) -> list[str]:
        command_args = [str(arg) for arg in args]
        if any(arg == "--float-policy" or arg.startswith("--float-policy=") for arg in command_args):
            raise ValueError("--float-policy is fixed by the ShardLoomClient configuration")
        if any(arg == "--recursion-limit" or arg.startswith("--recursion-limit=") for arg in command_args):
            raise ValueError("--recursion-limit is fixed by the ShardLoomClient configuration")
        if self.float_policy != "strict":
            command_args.extend(("--float-policy", self.float_policy))
        if self.recursion_limit != 1000:
            command_args.extend(("--recursion-limit", str(self.recursion_limit)))
        self._append_json_format(command_args)
        return command_args

    def _worker_enabled(self) -> bool:
        if self._worker_disabled:
            return False
        if self._timeout is not None and os.name == "nt":
            return False
        configured = self._effective_env().get(ENV_PERSISTENT_WORKER)
        if configured is not None:
            return _env_truthy(configured)
        if self._use_persistent_worker is not None:
            return self._use_persistent_worker
        return True

    def _close_worker(self) -> None:
        process = self._worker_process
        self._worker_process = None
        self._worker_stdout_buffer = b""
        if process is None:
            return
        if process.stdin is not None:
            try:
                process.stdin.close()
            except OSError:
                pass
        if process.poll() is None:
            try:
                process.wait(timeout=0.2)
            except subprocess.TimeoutExpired:
                process.terminate()
                try:
                    process.wait(timeout=0.5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=0.5)
        for pipe in (process.stdout, process.stderr):
            if pipe is not None:
                try:
                    pipe.close()
                except OSError:
                    pass

    def _binary_parts(self) -> list[str]:
        binary = self._resolved_binary()
        if isinstance(binary, (str, os.PathLike)):
            return [str(binary)]
        if not binary:
            raise ValueError("ShardLoom binary command cannot be empty")
        return [str(part) for part in binary]

    def _resolved_binary(self) -> Binary:
        if self._binary is not None:
            return self._binary
        if self._resolved_binary_cache is not None:
            return self._resolved_binary_cache

        effective_env = self._effective_env()
        env_binary = effective_env.get(ENV_BINARY)
        if env_binary:
            self._resolved_binary_cache = self._resolve_configured_binary(
                env_binary, effective_env
            )
            return self._resolved_binary_cache

        if self._repo_root is not None:
            candidate = self._repo_binary_candidate()
            if candidate is not None:
                self._resolved_binary_cache = candidate
                return self._resolved_binary_cache

        bundled_binary = self._bundled_binary_candidate()
        if bundled_binary is not None:
            self._resolved_binary_cache = bundled_binary
            return self._resolved_binary_cache

        import shutil

        path_binary = shutil.which("shardloom", path=effective_env.get("PATH"))
        if path_binary is not None:
            self._resolved_binary_cache = path_binary
            return self._resolved_binary_cache

        raise ShardLoomBinaryNotFoundError(
            "ShardLoom CLI binary could not be resolved. Install a supported "
            "ShardLoom wheel with a bundled CLI, install the ShardLoom CLI "
            "package, put `shardloom` on PATH, set SHARDLOOM_BIN to a valid "
            "binary, or set SHARDLOOM_REPO_ROOT to a checkout with "
            "target/release or target/debug binaries."
        )

    def _effective_env(self) -> Mapping[str, str]:
        if self._env is None:
            return os.environ
        effective_env = dict(os.environ)
        effective_env.update(self._env)
        return effective_env

    def _resolve_configured_binary(self, value: str, env: Mapping[str, str]) -> str:
        configured = value.strip()
        if configured == "":
            raise ShardLoomBinaryNotFoundError(f"{ENV_BINARY} must not be empty")
        if _looks_like_path(configured):
            candidate = Path(configured).expanduser()
            if not candidate.is_absolute():
                candidate = (self._cwd or Path.cwd()) / candidate
            if candidate.is_file():
                return str(candidate)
            raise ShardLoomBinaryNotFoundError(
                f"{ENV_BINARY} points to {configured!r}, but that file does "
                "not exist. Set SHARDLOOM_BIN to the compiled ShardLoom CLI "
                "binary or remove it to use PATH discovery."
            )
        import shutil

        resolved = shutil.which(configured, path=env.get("PATH"))
        if resolved is not None:
            return resolved
        raise ShardLoomBinaryNotFoundError(
            f"{ENV_BINARY}={configured!r} was not found on PATH. Install the "
            "ShardLoom CLI package, put the binary on PATH, or set "
            "SHARDLOOM_BIN to an absolute binary path."
        )

    def _repo_binary_candidate(self) -> Path | None:
        suffixes = (".exe", "") if os.name == "nt" else ("",)
        for profile in self._profile_order:
            for suffix in suffixes:
                candidate = self._repo_root / "target" / profile / f"shardloom{suffix}"
                if candidate.is_file():
                    return candidate
        return None

    def _bundled_binary_candidate(self) -> str | None:
        from importlib import resources as importlib_resources

        executable = "shardloom.exe" if os.name == "nt" else "shardloom"
        for tag in _bundled_cli_platform_tags():
            resource = importlib_resources.files("shardloom").joinpath(
                BUNDLED_CLI_RESOURCE_DIR,
                tag,
                executable,
            )
            try:
                if not resource.is_file():
                    continue
                with importlib_resources.as_file(resource) as candidate:
                    candidate_path = Path(candidate)
                    if _is_executable_file(candidate_path):
                        return str(candidate_path)
            except (FileNotFoundError, ModuleNotFoundError, OSError):
                continue
        return None

    @staticmethod
    def _append_json_format(command: list[str]) -> None:
        if "--format" not in command:
            command.extend(["--format", "json"])
            return
        index = command.index("--format")
        try:
            value = command[index + 1]
        except IndexError as exc:
            raise ValueError("--format requires a value") from exc
        if value != "json":
            raise ValueError("ShardLoom Python client requires --format json")

    @staticmethod
    def _parse_stdout(stdout: str, command: Sequence[str]) -> OutputEnvelope:
        first_line = stdout.splitlines()[0] if stdout else ""
        if not first_line:
            raise ShardLoomProtocolError(
                f"ShardLoom command emitted no JSON output: {' '.join(command)}"
            )
        try:
            payload = json.loads(first_line)
        except json.JSONDecodeError as exc:
            raise ShardLoomProtocolError(
                f"ShardLoom command emitted invalid JSON: {exc}"
            ) from exc
        if not isinstance(payload, dict):
            raise ShardLoomProtocolError("ShardLoom JSON output envelope must be an object")
        try:
            return OutputEnvelope.from_json(payload)
        except ValueError as exc:
            raise ShardLoomProtocolError(str(exc)) from exc


def _redact_command_for_error(command: Sequence[str]) -> tuple[str, ...]:
    return tuple(_redact_command_part_for_error(part) for part in command)


def _redact_command_part_for_error(part: str) -> str:
    if len(part) > _MAX_COMMAND_PART_REDACTION_CHARS:
        return f"<redacted-large-arg:{len(part)}chars>"
    return _URI_WITH_AUTHORITY_RE.sub(_redact_uri_match_for_error, part)


def _redact_uri_match_for_error(match: re.Match[str]) -> str:
    scheme = match.group("scheme")
    body = match.group("body")
    body_without_query = re.split(r"[?#]", body, maxsplit=1)[0]
    authority, separator, path = body_without_query.partition("/")
    redacted_authority = _redact_uri_authority_for_error(scheme, authority)
    return f"{scheme}://{redacted_authority}{separator}{path}"


def _redact_uri_authority_for_error(scheme: str, authority: str) -> str:
    normalized_scheme = scheme.lower()
    if normalized_scheme in {"abfs", "abfss"} and not _adls_authority_has_userinfo(
        authority
    ):
        return authority
    if "@" not in authority:
        return authority
    return "<redacted>@" + authority.rsplit("@", 1)[1]


def _adls_authority_has_userinfo(authority: str) -> bool:
    if authority.count("@") > 1:
        return True
    container, separator, _account = authority.partition("@")
    return bool(separator and ":" in container)


def _iter_fanout_outputs(
    fanout_outputs: FanoutOutputs | None,
) -> tuple[tuple[str, str], ...]:
    if fanout_outputs is None:
        return ()
    if isinstance(fanout_outputs, Mapping):
        items = fanout_outputs.items()
    else:
        items = fanout_outputs
    normalized: list[tuple[str, str]] = []
    for item in items:
        fanout_format, fanout_path = item
        normalized.append((str(fanout_format), str(fanout_path)))
    return tuple(normalized)


def _schema_command_arg(
    schema: Mapping[str, object] | Sequence[tuple[str, object]] | str | None,
) -> str | None:
    if schema is None:
        return None
    if isinstance(schema, str):
        value = schema.strip()
        return value or None
    items = schema.items() if isinstance(schema, Mapping) else schema
    parts: list[str] = []
    for name, dtype in items:
        name_text = str(name).strip()
        dtype_text = str(dtype).strip()
        if not name_text or not dtype_text:
            raise ValueError("schema entries must have non-empty column names and dtype values")
        parts.append(f"{name_text}:{dtype_text}")
    return ",".join(parts) if parts else None


def _jsonl_object_rows(value: str, *, field_name: str) -> tuple[Mapping[str, Any], ...]:
    rows: list[Mapping[str, Any]] = []
    for line_number, line in enumerate(value.splitlines(), start=1):
        text = line.strip()
        if not text:
            continue
        try:
            payload = json.loads(text)
        except json.JSONDecodeError as exc:
            raise ShardLoomProtocolError(
                f"ShardLoom field {field_name} contains invalid JSONL at line {line_number}"
            ) from exc
        if not isinstance(payload, Mapping):
            raise ShardLoomProtocolError(
                f"ShardLoom field {field_name} line {line_number} is not a JSON object"
            )
        rows.append(dict(payload))
    return tuple(rows)


def _bundled_cli_platform_tags() -> tuple[str, ...]:
    system = _normalized_bundled_cli_system_tag()
    arch = _normalized_bundled_cli_arch_tag()
    primary = f"{system}-{arch}"
    aliases: list[str] = [primary]
    if system == "macos" and arch == "aarch64":
        aliases.append("macos-arm64")
    if system == "windows":
        aliases.append(f"win-{arch}")
    return tuple(dict.fromkeys(aliases))


def _normalized_bundled_cli_system_tag() -> str:
    import platform

    raw = platform.system().strip().lower()
    if raw == "darwin":
        return "macos"
    if raw.startswith("msys") or raw.startswith("mingw") or raw == "windows":
        return "windows"
    return raw or "unknown"


def _normalized_bundled_cli_arch_tag() -> str:
    import platform

    raw = platform.machine().strip().lower()
    if raw in {"amd64", "x64"}:
        return "x86_64"
    if raw == "arm64":
        return "aarch64"
    return raw or "unknown"


def _is_executable_file(path: Path) -> bool:
    if not path.is_file():
        return False
    if os.name == "nt":
        return True
    return os.access(path, os.X_OK)


def _looks_like_path(value: str) -> bool:
    path = Path(value)
    separators = [os.sep]
    if os.altsep is not None:
        separators.append(os.altsep)
    return path.is_absolute() or any(separator in value for separator in separators)


def _profile_order_from_env(env: Mapping[str, str]) -> tuple[str, ...]:
    raw = env.get(ENV_PROFILE_ORDER)
    if raw is None or raw.strip() == "":
        return DEFAULT_PROFILE_ORDER
    values = tuple(part.strip() for part in raw.split(",") if part.strip())
    return values or DEFAULT_PROFILE_ORDER


def _timeout_from_env(env: Mapping[str, str]) -> float | None:
    raw = env.get(ENV_TIMEOUT_SECONDS)
    if raw is None or raw.strip() == "":
        return None
    try:
        return float(raw)
    except ValueError as exc:
        raise ValueError(f"{ENV_TIMEOUT_SECONDS} must be a number of seconds") from exc


# Keep the original shardloom.client import surface. Ordinary SQL and
# DataFrame requests only need the workflow route and execution envelopes.
if _TYPE_CHECKING:
    from .execution_resources import merge_resource_limits as merge_resource_limits
    from .models import (
        ClaimSummary as ClaimSummary,
        EvidenceSummary as EvidenceSummary,
        RuntimeActivationSummary as RuntimeActivationSummary,
    )
    from ._client_reports import *  # noqa: F403

__getattr__, __dir__, __all__ = _deferred_exports(
    globals(), {
        **_models._SUMMARY_TYPES,
        **dict.fromkeys(_reports._OWNERS, "_client_reports"),
        "merge_resource_limits": "execution_resources",
    },
    modules={
        "math": "math", "csv": "csv", "platform": "platform", "selectors": "selectors", "shutil": "shutil",
        "time": "time", "importlib_resources": "importlib.resources",
    },
)
