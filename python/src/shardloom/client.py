"""Subprocess client for ShardLoom's CLI JSON protocol."""

from __future__ import annotations

import csv
import json
import math
import os
import platform
import re
import selectors
import shutil
import subprocess
import threading
import time
from importlib import resources as importlib_resources
from pathlib import Path
from typing import TYPE_CHECKING as _TYPE_CHECKING
from typing import Any, Mapping, Sequence, Union

from . import _client_reports as _reports
from ._exports import deferred_exports as _deferred_exports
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
from .models import (
    ClaimSummary,
    Diagnostic,
    EvidenceSummary,
    OutputEnvelope,
    RuntimeActivationSummary,
)
from .execution_resources import (
    ExecutionResourceLimits, ExecutionResources, optional_resources, merge_resource_limits,
    resolve_resources, resource_command_args,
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
    def activation_summary(self) -> RuntimeActivationSummary:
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
    def activation_summary(self) -> RuntimeActivationSummary:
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


class ShardLoomClient:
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
        self._resources = optional_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, limits=resource_limits,
        )
        self._resource_limits = merge_resource_limits(
            resource_limits, self._resources.limits if self._resources is not None else None,
        )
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
    def resources(self) -> ExecutionResources | None:
        """Return this client's explicit allocation, independent of its transport."""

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

    def _native_backend_for(self, allocation: ExecutionResources | None = None):
        from ._native_backend import NativeBackend
        if self.transport != "native":
            raise ValueError("this operation requires transport='native'")
        if allocation is not None:
            resolve_resources(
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

    def status(self, *, check: bool = True) -> OutputEnvelope:
        """Return the CLI status envelope."""

        return self.run(["status"], check=check)

    def doctor(self, *, check: bool = True) -> OutputEnvelope:
        """Return the side-effect-free v1 doctor envelope."""

        return self.run(["doctor"], check=check)

    def support_bundle(
        self,
        *,
        note: str | None = None,
        include_defaults: bool = True,
        check: bool = True,
    ) -> OutputEnvelope:
        """Return a redacted support-bundle envelope without writing files."""

        args: list[CommandPart] = ["support-bundle"]
        if note is not None:
            args.extend(["--note", note])
        if include_defaults:
            args.append("--include-defaults")
        return self.run(args, check=check)

    def runs_today(self, *, check: bool = True) -> _reports.RunsTodaySupportMatrix:
        """Return the generated current-support matrix."""

        return _reports.RunsTodaySupportMatrix(self.run(["runs-today"], check=check))

    def command_metadata(
        self, command: str | None = None, *, check: bool = True
    ) -> _reports.CommandMetadataReport:
        """Return side-effect-free CLI command registry metadata."""

        args = ["command-metadata"]
        if command is not None:
            args.append(command)
        return _reports.CommandMetadataReport(self.run(args, check=check))

    def evidence_schema(
        self, surface: str | None = None, *, check: bool = True
    ) -> _reports.EvidenceSchemaRegistryReport:
        """Return side-effect-free evidence field schema registry metadata."""

        args = ["evidence-schema"]
        if surface is not None:
            args.append(surface)
        return _reports.EvidenceSchemaRegistryReport(self.run(args, check=check))

    def api_compat_plan(self, *, check: bool = True) -> OutputEnvelope:
        """Return the CLI/API JSON compatibility plan envelope."""

        return self.run(["api-compat-plan"], check=check)

    def rest_api_contract_plan(self, *, check: bool = True) -> _reports.RestApiContractPlan:
        """Return the CG-23 REST/OpenAPI contract plan envelope."""

        return _reports.RestApiContractPlan(self.run(["rest-api-contract-plan"], check=check))

    def serve_discovery_contract(
        self,
        *,
        bind: str = "127.0.0.1:8787",
        check: bool = True,
    ) -> _reports.RestApiDiscoveryContract:
        """Return `serve --mode discovery` contract output without starting a server."""

        return _reports.RestApiDiscoveryContract(
            self.run(["serve", "--mode", "discovery", "--bind", bind], check=check)
        )

    def rest_api_plan_preview(
        self,
        scenario: str = "certified-local-batch",
        *,
        check: bool = True,
    ) -> _reports.RestApiPlanPreview:
        """Return a CG-23 plan/explain/validate/certification preview envelope."""

        return _reports.RestApiPlanPreview(
            self.run(["rest-api-plan-preview", scenario], check=check)
        )

    def rest_api_local_lifecycle(
        self,
        scenario: str = "certified-local-batch",
        *,
        check: bool = True,
    ) -> _reports.RestApiLocalLifecycle:
        """Return a CG-23 certified local lifecycle/result delivery envelope."""

        return _reports.RestApiLocalLifecycle(
            self.run(["rest-api-local-lifecycle", scenario], check=check)
        )

    def rest_api_event_stream(
        self,
        scenario: str = "certified-live-fixture",
        *,
        check: bool = True,
    ) -> _reports.RestApiEventStream:
        """Return a CG-23 live/hybrid event stream contract envelope."""

        return _reports.RestApiEventStream(
            self.run(["rest-api-event-stream", scenario], check=check)
        )

    def rest_api_security_governance(
        self,
        scenario: str = "safe-local-default",
        *,
        check: bool = True,
    ) -> _reports.RestApiSecurityGovernance:
        """Return a CG-23 security/governance/agent contract envelope."""

        return _reports.RestApiSecurityGovernance(
            self.run(["rest-api-security-governance", scenario], check=check)
        )

    def rest_api_data_plane(
        self,
        scenario: str = "artifact-reference-default",
        *,
        check: bool = True,
    ) -> _reports.RestApiDataPlane:
        """Return a CG-23 data-plane/standards boundary contract envelope."""

        return _reports.RestApiDataPlane(self.run(["rest-api-data-plane", scenario], check=check))

    def python_wrapper_plan(self, *, check: bool = True) -> OutputEnvelope:
        """Return the Python wrapper foundation plan envelope."""

        return self.run(["python-wrapper-plan"], check=check)

    def capabilities(self, scope: str | None = None, *, check: bool = True) -> OutputEnvelope:
        """Return a capability-discovery envelope for the optional scope."""

        args = ["capabilities"]
        if scope is not None:
            args.append(scope)
        return self.run(args, check=check)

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

        resources = optional_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )
        args: list[CommandPart] = ["route", surface]
        if input_uri is not None:
            args.extend(["--input", str(input_uri)])
        if input_format is not None:
            args.extend(["--input-format", input_format])
        source_schema_arg = _schema_command_arg(source_schema)
        if source_schema_arg is not None:
            args.extend(["--source-schema", source_schema_arg])
        source_bindings_arg = _source_bindings_command_arg(source_bindings)
        if source_bindings_arg is not None:
            args.extend(["--source-bindings", source_bindings_arg])
        if sql_statement is not None:
            args.extend(["--sql", sql_statement])
        if plan_summary is not None:
            args.extend(["--plan", plan_summary])
        args.extend(["--request", requested_output])
        if output_ref is not None:
            args.extend(["--output", str(output_ref)])
        for fanout_format, fanout_path in _iter_fanout_outputs(fanout_outputs):
            args.extend(["--fanout-output", f"{fanout_format}={fanout_path}"])
        args.extend(["--execution-policy", execution_policy])
        args.extend(["--materialization-policy", materialization_policy])
        args.extend(["--evidence-level", evidence_level])
        if bounded is not None:
            args.extend(["--bounded", "true" if bounded else "false"])
        _append_public_vortex_payload_args(
            args,
            native_vortex_operation_family=native_vortex_operation_family,
            native_vortex_right_input=native_vortex_right_input,
            vortex_primitive=vortex_primitive,
            vortex_predicate=vortex_predicate,
            vortex_columns=vortex_columns,
            vortex_source_order_limit=vortex_source_order_limit,
            vortex_sample_seed=vortex_sample_seed,
            vortex_sample_fraction=vortex_sample_fraction,
            vortex_sample_replacement=vortex_sample_replacement,
            vortex_sample_weight_column=vortex_sample_weight_column,
            vortex_duplicate_keep=vortex_duplicate_keep,
            vortex_deduplicate_key_columns=vortex_deduplicate_key_columns,
            vortex_expression_projection=vortex_expression_projection,
            vortex_melt_projection=vortex_melt_projection,
            vortex_explode_projection=vortex_explode_projection,
            vortex_pivot_projection=vortex_pivot_projection,
            vortex_rolling_window=vortex_rolling_window,
            vortex_sort_rows=vortex_sort_rows,
            vortex_aggregate=vortex_aggregate,
            resources=resources,
            spill=spill,
        )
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

        if self.transport == "native":
            request = dict(locals())
            request.pop("self")
            allocation = resolve_resources(
                memory_gb=memory_gb, memory_bytes=memory_bytes,
                max_parallelism=max_parallelism, resources=resources,
                inherited=self.resources, limits=self.resource_limits,
            )
            return self._native_backend_for(allocation).execute(request, allocation, check=check)
        args = self._public_workflow_facade_args(
            "run",
            surface,
            input_uri=input_uri,
            input_format=input_format,
            source_schema=source_schema,
            source_bindings=source_bindings,
            sql_statement=sql_statement,
            plan_summary=plan_summary,
            requested_output=requested_output,
            output_ref=output_ref,
            execution_policy=execution_policy,
            materialization_policy=materialization_policy,
            evidence_level=evidence_level,
            bounded=bounded,
            allow_overwrite=allow_overwrite,
            fanout_outputs=fanout_outputs,
            native_vortex_operation_family=native_vortex_operation_family,
            native_vortex_right_input=native_vortex_right_input,
            vortex_primitive=vortex_primitive,
            vortex_predicate=vortex_predicate,
            vortex_columns=vortex_columns,
            vortex_source_order_limit=vortex_source_order_limit,
            vortex_sample_seed=vortex_sample_seed,
            vortex_sample_fraction=vortex_sample_fraction,
            vortex_sample_replacement=vortex_sample_replacement,
            vortex_sample_weight_column=vortex_sample_weight_column,
            vortex_duplicate_keep=vortex_duplicate_keep,
            vortex_deduplicate_key_columns=vortex_deduplicate_key_columns,
            vortex_expression_projection=vortex_expression_projection,
            vortex_melt_projection=vortex_melt_projection,
            vortex_explode_projection=vortex_explode_projection,
            vortex_pivot_projection=vortex_pivot_projection,
            vortex_rolling_window=vortex_rolling_window,
            vortex_sort_rows=vortex_sort_rows,
            vortex_aggregate=vortex_aggregate,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism,
            spill=spill,
        )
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
            allocation = resolve_resources(
                memory_gb=kwargs.get("memory_gb"), memory_bytes=kwargs.get("memory_bytes"),
                max_parallelism=kwargs.get("max_parallelism"), resources=kwargs.get("resources"),
                inherited=self.resources, limits=self.resource_limits,
            )
            iterator = self._native_backend_for(allocation).batches(request, allocation, batch_rows)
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
        self,
        command: str,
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
    ) -> list[CommandPart]:
        resources = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )
        args: list[CommandPart] = [command, surface]
        if input_uri is not None:
            args.extend(["--input", str(input_uri)])
        if input_format is not None:
            args.extend(["--input-format", input_format])
        source_schema_arg = _schema_command_arg(source_schema)
        if source_schema_arg is not None:
            args.extend(["--source-schema", source_schema_arg])
        source_bindings_arg = _source_bindings_command_arg(source_bindings)
        if source_bindings_arg is not None:
            args.extend(["--source-bindings", source_bindings_arg])
        if sql_statement is not None:
            args.extend(["--sql", sql_statement])
        if plan_summary is not None:
            args.extend(["--plan", plan_summary])
        args.extend(["--request", requested_output])
        if output_ref is not None:
            args.extend(["--output", str(output_ref)])
        for fanout_format, fanout_path in _iter_fanout_outputs(fanout_outputs):
            args.extend(["--fanout-output", f"{fanout_format}={fanout_path}"])
        args.extend(["--execution-policy", execution_policy])
        args.extend(["--materialization-policy", materialization_policy])
        args.extend(["--evidence-level", evidence_level])
        if bounded is not None:
            args.extend(["--bounded", "true" if bounded else "false"])
        if allow_overwrite:
            args.append("--allow-overwrite")
        _append_public_vortex_payload_args(
            args,
            native_vortex_operation_family=native_vortex_operation_family,
            native_vortex_right_input=native_vortex_right_input,
            vortex_primitive=vortex_primitive,
            vortex_predicate=vortex_predicate,
            vortex_columns=vortex_columns,
            vortex_source_order_limit=vortex_source_order_limit,
            vortex_sample_seed=vortex_sample_seed,
            vortex_sample_fraction=vortex_sample_fraction,
            vortex_sample_replacement=vortex_sample_replacement,
            vortex_sample_weight_column=vortex_sample_weight_column,
            vortex_duplicate_keep=vortex_duplicate_keep,
            vortex_deduplicate_key_columns=vortex_deduplicate_key_columns,
            vortex_expression_projection=vortex_expression_projection,
            vortex_melt_projection=vortex_melt_projection,
            vortex_explode_projection=vortex_explode_projection,
            vortex_pivot_projection=vortex_pivot_projection,
            vortex_rolling_window=vortex_rolling_window,
            vortex_sort_rows=vortex_sort_rows,
            vortex_aggregate=vortex_aggregate,
            resources=resources,
            spill=spill,
        )
        return args

    def engine_selection_plan(
        self,
        engine: str = "auto",
        *,
        boundedness: str = "snapshot",
        update_mode: str = "snapshot",
        output_mode: str = "snapshot",
        check: bool = True,
    ) -> _reports.EngineSelectionPlan:
        """Return the CG-22 report-only engine-selection plan."""

        return _reports.EngineSelectionPlan(
            self.run(
                [
                    "engine-selection-plan",
                    engine,
                    boundedness,
                    update_mode,
                    output_mode,
                ],
                check=check,
            )
        )

    def engine_capability_matrix(self, *, check: bool = True) -> _reports.EngineCapabilityMatrix:
        """Return the CG-22 report-only per-engine capability matrix."""

        return _reports.EngineCapabilityMatrix(self.run(["engine-capability-matrix"], check=check))

    def workload_certification_dossier(
        self,
        scenario: str = "local-vortex-count",
        *,
        check: bool = True,
    ) -> _reports.WorkloadCertificationDossier:
        """Return a workload-scoped cross-CG certification dossier."""

        return _reports.WorkloadCertificationDossier(
            self.run(["workload-certification-dossier", scenario], check=check)
        )

    def claim_gate_closeout(self, *, check: bool = True) -> _reports.ClaimGateCloseoutReport:
        """Return the P7 claim-gate and release-readiness closeout report."""

        return _reports.ClaimGateCloseoutReport(self.run(["claim-gate-closeout"], check=check))

    def compute_capability_matrix(self, *, check: bool = True) -> _reports.ComputeCapabilityMatrix:
        """Return the P7.4 report-only compute capability coverage matrix."""

        return _reports.ComputeCapabilityMatrix(self.run(["compute-capability-matrix"], check=check))

    def semantic_conformance_suite(self, *, check: bool = True) -> _reports.SemanticConformanceSuite:
        """Return the P7.4 ShardLoomNative semantic conformance suite report."""

        return _reports.SemanticConformanceSuite(self.run(["semantic-conformance-suite"], check=check))

    def live_change_contract_plan(self, *, check: bool = True) -> _reports.LiveChangeContractPlan:
        """Return the CG-22 report-only live change contract."""

        return _reports.LiveChangeContractPlan(self.run(["live-change-contract-plan"], check=check))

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
    ) -> _reports.LiveFixtureRunReport:
        """Run the explicit CG-22 in-memory live fixture command."""

        allocation = resolve_resources(
            memory_gb=memory_gb,
            memory_bytes=memory_bytes,
            max_parallelism=max_parallelism,
            resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )

        args = ["live-fixture-run", operator]
        if argument is not None:
            args.append(str(argument) if isinstance(argument, str) else _columns_arg(argument))
        args.extend(resource_command_args(allocation))
        return _reports.LiveFixtureRunReport(self.run(args, check=check))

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
    ) -> _reports.HybridOverlayRunReport:
        """Run the explicit CG-22 in-memory hybrid overlay fixture command."""

        allocation = resolve_resources(
            memory_gb=memory_gb,
            memory_bytes=memory_bytes,
            max_parallelism=max_parallelism,
            resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )

        args = ["hybrid-overlay-run", operator]
        if argument is not None:
            args.append(str(argument) if isinstance(argument, str) else _columns_arg(argument))
        args.extend(resource_command_args(allocation))
        return _reports.HybridOverlayRunReport(self.run(args, check=check))

    def live_hybrid_state_transition_smoke(
        self,
        *,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> _reports.LiveHybridStateTransitionReport:
        """Run the bounded CG-22 state-transition retry/cancel/cleanup fixture."""

        allocation = resolve_resources(
            memory_gb=memory_gb,
            memory_bytes=memory_bytes,
            max_parallelism=max_parallelism,
            resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )

        return _reports.LiveHybridStateTransitionReport(
            self.run(["live-hybrid-state-transition-smoke", *resource_command_args(allocation)], check=check)
        )

    def live_hybrid_durable_checkpoint_smoke(
        self,
        checkpoint_dir: str | os.PathLike[str],
        *,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> _reports.LiveHybridDurableCheckpointReport:
        """Run the bounded CG-22 local checkpoint/changelog fixture."""

        allocation = resolve_resources(
            memory_gb=memory_gb,
            memory_bytes=memory_bytes,
            max_parallelism=max_parallelism,
            resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )

        return _reports.LiveHybridDurableCheckpointReport(
            self.run(
                ["live-hybrid-durable-checkpoint-smoke", str(checkpoint_dir), *resource_command_args(allocation)],
                check=check,
            )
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
    ) -> _reports.LocalDistributedFixtureRunReport:
        """Run the scoped local distributed fixture command."""

        allocation = resolve_resources(
            memory_gb=memory_gb,
            memory_bytes=memory_bytes,
            max_parallelism=max_parallelism,
            resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )

        return _reports.LocalDistributedFixtureRunReport(
            self.run(
                ["distributed-local-fixture-run", str(worker_count), fault_mode, *resource_command_args(allocation)],
                check=check,
            )
        )

    def explain(self, operation: str, *, check: bool = True) -> OutputEnvelope:
        """Return the report-only explain envelope for an operation summary."""

        return self.run(["explain", operation], check=check)

    def optimizer_plan(self, *, check: bool = True) -> _reports.EvidenceAwareOptimizerTraceReport:
        """Return the report-only evidence-aware optimizer trace."""

        return _reports.EvidenceAwareOptimizerTraceReport(
            self.run(["optimizer-plan"], check=check)
        )

    def session_cache_smoke(self, *, check: bool = True) -> _reports.SessionCacheSmokeReport:
        """Run the scoped CLI session-cache lifecycle smoke."""

        return _reports.SessionCacheSmokeReport(
            self.run(["session-cache-smoke"], check=check)
        )

    def estimate(self, operation: str, *, check: bool = True) -> OutputEnvelope:
        """Return the report-only estimate envelope for an operation summary."""

        return self.run(["estimate", operation], check=check)

    def workflow_unsupported_plan(
        self,
        operation: str,
        workflow_summary: str,
        target_ref: str | os.PathLike[str] | None = None,
        *,
        check: bool = False,
    ) -> OutputEnvelope:
        """Return a report-only unsupported workflow-operation envelope."""

        command = ["workflow-unsupported-plan", operation, workflow_summary]
        if target_ref is not None:
            command.append(str(target_ref))
        return self.run(command, check=check)

    def vortex_prepare(
        self,
        source_path: str | os.PathLike[str],
        target_vortex_path: str | os.PathLike[str],
        *,
        input_format: str | None = None,
        schema: Mapping[str, object] | Sequence[tuple[str, object]] | str | None = None,
        allow_overwrite: bool = False,
        certification_level: str = "ingest_certified",
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        delta_source_path: str | os.PathLike[str] | None = None,
        delta_target_vortex_path: str | os.PathLike[str] | None = None,
        delta_update_mode: str = "append-only",
        check: bool = True,
    ) -> _reports.VortexIngestSmokeReport:
        """Prepare local compatibility input as a Vortex artifact."""

        resources = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )
        command: list[CommandPart] = [
            "vortex-prepare",
            str(source_path),
            str(target_vortex_path),
        ]
        if input_format is not None:
            command.extend(["--input-format", input_format])
        schema_arg = _schema_command_arg(schema)
        if schema_arg is not None:
            command.extend(["--schema", schema_arg])
        if allow_overwrite:
            command.append("--allow-overwrite")
        if certification_level != "ingest_certified":
            command.extend(["--certification-level", certification_level])
        command.extend(resource_command_args(resources))
        if delta_source_path is not None:
            command.extend(["--delta-source", str(delta_source_path)])
        if delta_target_vortex_path is not None:
            command.extend(["--delta-target", str(delta_target_vortex_path)])
        if delta_update_mode != "append-only":
            command.extend(["--delta-update-mode", delta_update_mode])
        return _reports.VortexIngestSmokeReport(self.run(command, check=check))

    def execution_certificate_plan(self, *, check: bool = True) -> OutputEnvelope:
        """Return the report-only execution certificate planning envelope."""

        return self.run(["execution-certificate-plan"], check=check)

    def native_io_envelope_plan(self, *, check: bool = True) -> OutputEnvelope:
        """Return the report-only Native I/O envelope planning envelope."""

        return self.run(["native-io-envelope-plan"], check=check)

    def vortex_run(
        self,
        dataset_uri: str | os.PathLike[str],
        primitive: str,
        *,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        check: bool = True,
    ) -> OutputEnvelope:
        """Run the explicit `vortex-run` CLI command and parse its envelope."""

        if primitive.strip().lower() not in {"count", "count_all"}:
            allocation = resolve_resources(
                memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
                max_parallelism=max_parallelism, inherited=self.resources, limits=self.resource_limits,
            )
            return self.run(
                ["vortex-run", str(dataset_uri), primitive, *resource_command_args(allocation)],
                check=check,
            )
        return self.public_workflow_run(
            "cli", input_uri=dataset_uri, input_format="vortex",
            requested_output="collect", execution_policy="native_vortex",
            materialization_policy="zero_decode", evidence_level="runtime_smoke",
            bounded=True, vortex_primitive=primitive,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism,
            check=check,
        ).envelope

    def vortex_count(
        self,
        dataset_uri: str | os.PathLike[str],
        *,
        execute_local_encoded_count: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        check: bool = True,
    ) -> OutputEnvelope:
        """Run `vortex-count` with optional explicit local encoded execution."""

        args = ["vortex-count", str(dataset_uri)]
        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism, inherited=self.resources, limits=self.resource_limits,
        )
        if execute_local_encoded_count:
            args.append("--execute-local-encoded-count")
        args.extend(resource_command_args(allocation))
        return self.run(args, check=check)

    def vortex_count_where(
        self,
        dataset_uri: str | os.PathLike[str],
        predicate: str,
        *,
        execute_local_primitive: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        check: bool = True,
    ) -> OutputEnvelope:
        """Run `vortex-count-where` with optional explicit local execution."""

        if execute_local_primitive:
            return self.public_workflow_run(
                "cli",
                input_uri=dataset_uri,
                input_format="vortex",
                requested_output="collect",
                execution_policy="native_vortex",
                materialization_policy="zero_decode",
                evidence_level="runtime_smoke",
                bounded=True,
                vortex_primitive="count_where",
                vortex_predicate=predicate,
                memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
                max_parallelism=max_parallelism,
                check=check,
            ).envelope
        args = ["vortex-count-where", str(dataset_uri), predicate]
        _append_resource_execution_args(
            args,
            option="--execute-local-primitive",
            enabled=execute_local_primitive,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism,
        )
        return self.run(args, check=check)

    def vortex_filter(
        self,
        dataset_uri: str | os.PathLike[str],
        predicate: str,
        *,
        source_order_limit: int | None = None,
        execute_local_primitive: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        check: bool = True,
    ) -> OutputEnvelope:
        """Run `vortex-filter` with optional explicit local execution."""

        if execute_local_primitive:
            return self.public_workflow_run(
                "cli",
                input_uri=dataset_uri,
                input_format="vortex",
                requested_output="collect",
                execution_policy="native_vortex",
                materialization_policy="zero_decode",
                evidence_level="runtime_smoke",
                bounded=True,
                vortex_primitive="filter",
                vortex_predicate=predicate,
                vortex_source_order_limit=source_order_limit,
                memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
                max_parallelism=max_parallelism,
                check=check,
            ).envelope
        args = ["vortex-filter", str(dataset_uri), predicate]
        if source_order_limit is not None:
            args.extend(
                [
                    "--limit",
                    str(_positive_int("source_order_limit", source_order_limit)),
                ]
            )
        _append_resource_execution_args(
            args,
            option="--execute-local-primitive",
            enabled=execute_local_primitive,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism,
        )
        return self.run(args, check=check)

    def vortex_project(
        self,
        dataset_uri: str | os.PathLike[str],
        columns: str | Sequence[str],
        *,
        source_order_limit: int | None = None,
        execute_local_primitive: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        check: bool = True,
    ) -> OutputEnvelope:
        """Run `vortex-project` with optional explicit local execution."""

        if execute_local_primitive:
            return self.public_workflow_run(
                "cli",
                input_uri=dataset_uri,
                input_format="vortex",
                requested_output="collect",
                execution_policy="native_vortex",
                materialization_policy="zero_decode",
                evidence_level="runtime_smoke",
                bounded=True,
                vortex_primitive="project",
                vortex_columns=columns,
                vortex_source_order_limit=source_order_limit,
                memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
                max_parallelism=max_parallelism,
                check=check,
            ).envelope
        args = ["vortex-project", str(dataset_uri), _columns_arg(columns)]
        if source_order_limit is not None:
            args.extend(
                [
                    "--limit",
                    str(_positive_int("source_order_limit", source_order_limit)),
                ]
            )
        _append_resource_execution_args(
            args,
            option="--execute-local-primitive",
            enabled=execute_local_primitive,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism,
        )
        return self.run(args, check=check)

    def vortex_filter_project(
        self,
        dataset_uri: str | os.PathLike[str],
        predicate: str,
        columns: str | Sequence[str],
        *,
        source_order_limit: int | None = None,
        execute_local_primitive: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        check: bool = True,
    ) -> OutputEnvelope:
        """Run `vortex-filter-project` with optional explicit local execution."""

        if execute_local_primitive:
            return self.public_workflow_run(
                "cli",
                input_uri=dataset_uri,
                input_format="vortex",
                requested_output="collect",
                execution_policy="native_vortex",
                materialization_policy="zero_decode",
                evidence_level="runtime_smoke",
                bounded=True,
                vortex_primitive="filter_project",
                vortex_predicate=predicate,
                vortex_columns=columns,
                vortex_source_order_limit=source_order_limit,
                memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
                max_parallelism=max_parallelism,
                check=check,
            ).envelope
        args = [
            "vortex-filter-project",
            str(dataset_uri),
            predicate,
            _columns_arg(columns),
        ]
        if source_order_limit is not None:
            args.extend(
                [
                    "--limit",
                    str(_positive_int("source_order_limit", source_order_limit)),
                ]
            )
        _append_resource_execution_args(
            args,
            option="--execute-local-primitive",
            enabled=execute_local_primitive,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism,
        )
        return self.run(args, check=check)

    def local_vortex_primitive_smoke(
        self,
        dataset_uri: str | os.PathLike[str],
        *,
        predicate: str = "gte:value:3",
        columns: str | Sequence[str] = ("metric",),
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        check: bool = True,
    ) -> _reports.LocalVortexPrimitiveSmokeReport:
        """Run the certified local Vortex primitive workflow through explicit CLI flags."""

        resources = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )
        return _reports.LocalVortexPrimitiveSmokeReport(
            count=self.vortex_run(
                dataset_uri,
                "count",
                memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
                max_parallelism=max_parallelism,
                check=check,
            ),
            count_where=self.vortex_count_where(
                dataset_uri,
                predicate,
                execute_local_primitive=True,
                memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
                max_parallelism=max_parallelism,
                check=check,
            ),
            filter=self.vortex_filter(
                dataset_uri,
                predicate,
                execute_local_primitive=True,
                memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
                max_parallelism=max_parallelism,
                check=check,
            ),
            project=self.vortex_project(
                dataset_uri,
                columns,
                execute_local_primitive=True,
                memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
                max_parallelism=max_parallelism,
                check=check,
            ),
            filter_project=self.vortex_filter_project(
                dataset_uri,
                predicate,
                columns,
                execute_local_primitive=True,
                memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
                max_parallelism=max_parallelism,
                check=check,
            ),
        )


    def dynamic_work_shaping_plan(
        self, profile: str | None = None, *, check: bool = True
    ) -> OutputEnvelope:
        """Return the advisory dynamic work-shaping plan for an optional profile."""

        args = ["dynamic-work-shaping-plan"]
        if profile is not None:
            args.append(profile)
        return self.run(args, check=check)

    def sizing_feedback_plan(
        self,
        memory_gb: int,
        signals: str | Sequence[str],
        *,
        check: bool = True,
    ) -> OutputEnvelope:
        """Return the advisory dynamic sizing feedback plan."""

        if isinstance(signals, str):
            signals_text = signals
        else:
            signals_text = ",".join(signals)
        return self.run(
            ["sizing-feedback-plan", str(memory_gb), signals_text],
            check=check,
        )

    def benchmark_plan(
        self, scope: str | None = None, *, check: bool = True
    ) -> OutputEnvelope:
        """Return the benchmark plan for the optional scope."""

        args = ["benchmark-plan"]
        if scope is not None:
            args.append(scope)
        return self.run(args, check=check)

    def benchmark_constitution(
        self, scope: str | None = None, *, check: bool = True
    ) -> OutputEnvelope:
        """Return benchmark constitution validation for the optional scope."""

        args = ["benchmark-constitution"]
        if scope is not None:
            args.append(scope)
        return self.run(args, check=check)

    def benchmark_claim_evidence_plan(
        self, scope: str | None = None, *, check: bool = True
    ) -> OutputEnvelope:
        """Return benchmark claim-evidence planning for the optional scope."""

        args = ["benchmark-claim-evidence-plan"]
        if scope is not None:
            args.append(scope)
        return self.run(args, check=check)

    def world_class_sufficiency_plan(self, *, check: bool = True) -> OutputEnvelope:
        """Return the current CG-20 world-class sufficiency evidence envelope."""

        return self.run(["world-class-sufficiency-plan"], check=check)

    def translation_plan(
        self, target_uri: str | os.PathLike[str], *, check: bool = True
    ) -> OutputEnvelope:
        """Return a target translation or compatibility-output planning envelope."""

        return self.run(["translation-plan", str(target_uri)], check=check)

    def plan_import(
        self,
        format_kind: str,
        source_label: str,
        *,
        check: bool = True,
    ) -> OutputEnvelope:
        """Return a plan import portability envelope for the requested format."""

        return self.run(["plan-import", format_kind, source_label], check=check)

    def plan_export(self, format_kind: str = "native", *, check: bool = True) -> OutputEnvelope:
        """Return a plan export portability envelope for the requested format."""

        return self.run(["plan-export", format_kind], check=check)

    def vortex_output_plan(
        self, target_uri: str | os.PathLike[str], *, check: bool = True
    ) -> OutputEnvelope:
        """Return a Vortex output target preview envelope."""

        return self.run(["vortex-output-plan", str(target_uri)], check=check)

    def vortex_write_intent_plan(
        self,
        target_uri: str | os.PathLike[str],
        signals: str | Sequence[str],
        *,
        check: bool = True,
    ) -> OutputEnvelope:
        """Return Vortex write-intent readiness without writing output data."""

        return self.run(
            ["vortex-write-intent-plan", str(target_uri), _signals_arg(signals)],
            check=check,
        )

    def vortex_output_payload_plan(
        self,
        target_uri: str | os.PathLike[str],
        workspace_path: str | os.PathLike[str],
        signals: str | Sequence[str],
        *,
        check: bool = True,
    ) -> OutputEnvelope:
        """Return Vortex output payload readiness without writing an artifact."""

        return self.run(
            [
                "vortex-output-payload-plan",
                str(target_uri),
                str(workspace_path),
                _signals_arg(signals),
            ],
            check=check,
        )

    def vortex_staged_manifest_file_plan(
        self,
        workspace_path: str | os.PathLike[str],
        signals: str | Sequence[str],
        *,
        check: bool = True,
    ) -> OutputEnvelope:
        """Return staged manifest file readiness without writing a manifest."""

        return self.run(
            [
                "vortex-staged-manifest-file-plan",
                str(workspace_path),
                _signals_arg(signals),
            ],
            check=check,
        )

    def vortex_commit_marker_plan(
        self,
        workspace_path: str | os.PathLike[str],
        signals: str | Sequence[str],
        *,
        check: bool = True,
    ) -> OutputEnvelope:
        """Return commit marker readiness without writing a marker."""

        return self.run(
            [
                "vortex-commit-marker-plan",
                str(workspace_path),
                _signals_arg(signals),
            ],
            check=check,
        )

    def vortex_commit_intent_plan(
        self,
        target_uri: str | os.PathLike[str],
        signals: str | Sequence[str],
        *,
        check: bool = True,
    ) -> OutputEnvelope:
        """Return Vortex commit-intent readiness without committing manifests."""

        return self.run(
            ["vortex-commit-intent-plan", str(target_uri), _signals_arg(signals)],
            check=check,
        )

    def vortex_commit_protocol_plan(
        self,
        target_uri: str | os.PathLike[str],
        current_state: str,
        transition: str,
        signals: str | Sequence[str],
        *,
        check: bool = True,
    ) -> OutputEnvelope:
        """Return Vortex commit protocol state transition readiness."""

        return self.run(
            [
                "vortex-commit-protocol-plan",
                str(target_uri),
                current_state,
                transition,
                _signals_arg(signals),
            ],
            check=check,
        )

    def vortex_local_commit_recovery_plan(
        self,
        target_uri: str | os.PathLike[str],
        workspace_path: str | os.PathLike[str],
        signals: str | Sequence[str],
        *,
        check: bool = True,
    ) -> OutputEnvelope:
        """Return local commit recovery readiness without cleanup or rollback effects."""

        return self.run(
            [
                "vortex-local-commit-recovery-plan",
                str(target_uri),
                str(workspace_path),
                _signals_arg(signals),
            ],
            check=check,
        )

    def table_compat_plan(
        self,
        format_or_mode: str | None = None,
        scenario: str | None = None,
        *,
        check: bool = True,
    ) -> OutputEnvelope:
        """Return table-format compatibility planning for a format or table mode."""

        args = ["table-compat-plan"]
        if format_or_mode is not None:
            args.append(format_or_mode)
        if scenario is not None:
            args.append(scenario)
        return self.run(args, check=check)

    def table_intelligence_plan(self, *, check: bool = True) -> OutputEnvelope:
        """Return table-intelligence report-only readiness."""

        return self.run(["table-intelligence-plan"], check=check)

    def layout_health_plan(
        self, scenario: str = "healthy", *, check: bool = True
    ) -> OutputEnvelope:
        """Return layout-health planning for the requested fixture scenario."""

        return self.run(["layout-health-plan", scenario], check=check)

    def compaction_plan(
        self, scenario: str = "small-files", *, check: bool = True
    ) -> OutputEnvelope:
        """Return compaction planning for the requested fixture scenario."""

        return self.run(["compaction-plan", scenario], check=check)

    def catalog_metadata_gate(self, *, check: bool = True) -> OutputEnvelope:
        """Return the CG-9 catalog metadata gate report."""

        return self.run(["cg9-catalog-metadata-gate"], check=check)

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

        command = ["local-table-metadata-read-smoke"]
        command.extend(resource_command_args(allocation))
        return self.run(command, check=check)

    def object_store_runtime_gate(self, *, check: bool = True) -> OutputEnvelope:
        """Return the CG-10 object-store/distributed runtime promotion gate."""

        return self.run(["cg10-object-store-runtime-gate"], check=check)

    def object_store_request_plan(
        self, scenario: str = "ready", *, check: bool = True
    ) -> OutputEnvelope:
        """Return object-store request planning without remote IO."""

        return self.run(["object-store-request-plan", scenario], check=check)

    def object_store_range_plan(
        self, scenario: str = "s3-ranges", *, check: bool = True
    ) -> OutputEnvelope:
        """Return object-store byte-range planning without remote IO."""

        return self.run(["object-store-range-plan", scenario], check=check)

    def object_store_coalesce_plan(
        self, scenario: str = "s3-ranges", *, check: bool = True
    ) -> OutputEnvelope:
        """Return object-store request coalescing planning without remote IO."""

        return self.run(["object-store-coalesce-plan", scenario], check=check)

    def object_store_schedule_plan(
        self, scenario: str = "s3-ranges", *, check: bool = True
    ) -> OutputEnvelope:
        """Return object-store scheduling planning without remote IO."""

        return self.run(["object-store-schedule-plan", scenario], check=check)

    def object_store_checkpoint_retry_plan(
        self, scenario: str = "ready", *, check: bool = True
    ) -> OutputEnvelope:
        """Return object-store checkpoint/retry planning without remote IO."""

        return self.run(["object-store-checkpoint-retry-plan", scenario], check=check)

    def object_store_commit_plan(
        self, scenario: str = "ready", *, check: bool = True
    ) -> OutputEnvelope:
        """Return object-store commit planning without remote IO or writes."""

        return self.run(["object-store-commit-plan", scenario], check=check)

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

        command = ["object-store-read-smoke", str(local_object_path), "--profile", profile]
        if public_fixture_path is not None:
            command.extend(["--public-fixture-path", str(public_fixture_path)])
        if fixture_listing:
            command.append("--fixture-listing")
        if byte_range is not None:
            offset, length = byte_range
            command.extend(["--range", f"{offset}:{length}"])
        command.extend(resource_command_args(allocation))
        return self.run(command, check=check)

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

        command = [
            "object-store-partition-discovery-smoke",
            str(local_partition_root),
            "--profile",
            profile,
        ]
        if partition_columns is not None:
            columns = [
                str(column).strip()
                for column in partition_columns
                if str(column).strip()
            ]
            if columns:
                command.extend(["--partition-columns", ",".join(columns)])
        command.extend(resource_command_args(allocation))
        return self.run(command, check=check)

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

        command = [
            "object-store-write-smoke",
            str(source_path),
            str(target_object_path),
            "--profile",
            profile,
        ]
        if idempotency_key is not None:
            command.extend(["--idempotency-key", idempotency_key])
        if allow_overwrite:
            command.append("--allow-overwrite")
        if rollback_after_commit:
            command.append("--rollback-after-commit")
        command.extend(resource_command_args(allocation))
        return self.run(command, check=check)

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

        command = [
            "local-table-append-commit-rehearsal-smoke",
            str(target_manifest_path),
            "--profile",
            profile,
        ]
        if idempotency_key is not None:
            command.extend(["--idempotency-key", idempotency_key])
        if allow_overwrite:
            command.append("--allow-overwrite")
        if rollback_after_commit:
            command.append("--rollback-after-commit")
        command.extend(resource_command_args(allocation))
        return self.run(command, check=check)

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

        command = [
            "object-store-write-recovery-smoke",
            str(target_object_path),
            "--profile",
            profile,
        ]
        if idempotency_key is not None:
            command.extend(["--idempotency-key", idempotency_key])
        command.extend(resource_command_args(allocation))
        return self.run(command, check=check)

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

        command = [
            "local-table-commit-recovery-smoke",
            str(target_manifest_path),
            "--profile",
            profile,
        ]
        if idempotency_key is not None:
            command.extend(["--idempotency-key", idempotency_key])
        command.extend(resource_command_args(allocation))
        return self.run(command, check=check)

    def correctness_plan(self, *, check: bool = True) -> OutputEnvelope:
        """Return the correctness evidence planning surface."""

        return self.run(["correctness-plan"], check=check)

    def workflow_readiness_smoke(
        self,
        *,
        target_uri: str | os.PathLike[str] = DEFAULT_WORKFLOW_READINESS_TARGET_URI,
        workspace_path: str | os.PathLike[str] = DEFAULT_WORKFLOW_READINESS_WORKSPACE,
        compatibility_target_uri: str | os.PathLike[str] = (
            DEFAULT_WORKFLOW_READINESS_COMPATIBILITY_TARGET_URI
        ),
        remote_sources: Mapping[str, str | os.PathLike[str]] | None = None,
        check: bool = True,
    ) -> _reports.WorkflowReadinessSmokeReport:
        """Preview output, remote-data, and evidence readiness without side effects."""

        remote_items = _workflow_remote_source_items(remote_sources)
        output_commit = (
            _reports.WorkflowReadinessPlan(
                "vortex_output_target",
                self.vortex_output_plan(target_uri, check=check),
            ),
            _reports.WorkflowReadinessPlan(
                "compatibility_export_target",
                self.translation_plan(compatibility_target_uri, check=check),
            ),
            _reports.WorkflowReadinessPlan(
                "native_plan_export",
                self.plan_export("native", check=check),
            ),
            _reports.WorkflowReadinessPlan(
                "vortex_write_intent",
                self.vortex_write_intent_plan(
                    target_uri,
                    DEFAULT_VORTEX_WRITE_INTENT_SIGNALS,
                    check=check,
                ),
            ),
            _reports.WorkflowReadinessPlan(
                "vortex_output_payload",
                self.vortex_output_payload_plan(
                    target_uri,
                    workspace_path,
                    DEFAULT_VORTEX_OUTPUT_PAYLOAD_SIGNALS,
                    check=check,
                ),
            ),
            _reports.WorkflowReadinessPlan(
                "vortex_staged_manifest",
                self.vortex_staged_manifest_file_plan(
                    workspace_path,
                    DEFAULT_VORTEX_STAGED_MANIFEST_SIGNALS,
                    check=check,
                ),
            ),
            _reports.WorkflowReadinessPlan(
                "vortex_commit_marker",
                self.vortex_commit_marker_plan(
                    workspace_path,
                    DEFAULT_VORTEX_COMMIT_MARKER_SIGNALS,
                    check=check,
                ),
            ),
            _reports.WorkflowReadinessPlan(
                "vortex_commit_intent",
                self.vortex_commit_intent_plan(
                    target_uri,
                    DEFAULT_VORTEX_COMMIT_INTENT_SIGNALS,
                    check=check,
                ),
            ),
            _reports.WorkflowReadinessPlan(
                "vortex_commit_protocol",
                self.vortex_commit_protocol_plan(
                    target_uri,
                    "not-started",
                    "validate-intent",
                    DEFAULT_VORTEX_COMMIT_PROTOCOL_SIGNALS,
                    check=check,
                ),
            ),
            _reports.WorkflowReadinessPlan(
                "vortex_local_commit_recovery",
                self.vortex_local_commit_recovery_plan(
                    target_uri,
                    workspace_path,
                    DEFAULT_VORTEX_LOCAL_COMMIT_RECOVERY_SIGNALS,
                    check=check,
                ),
            ),
        )
        table_remote = (
            _reports.WorkflowReadinessPlan(
                "table_intelligence",
                self.table_intelligence_plan(check=check),
            ),
            _reports.WorkflowReadinessPlan(
                "table_compat_iceberg",
                self.table_compat_plan("iceberg", check=check),
            ),
            _reports.WorkflowReadinessPlan(
                "table_compat_delta",
                self.table_compat_plan("delta", check=check),
            ),
            _reports.WorkflowReadinessPlan(
                "layout_health",
                self.layout_health_plan("healthy", check=check),
            ),
            _reports.WorkflowReadinessPlan(
                "compaction",
                self.compaction_plan("small-files", check=check),
            ),
            _reports.WorkflowReadinessPlan(
                "catalog_metadata_gate",
                self.catalog_metadata_gate(check=check),
            ),
            _reports.WorkflowReadinessPlan(
                "object_store_request",
                self.object_store_request_plan("ready", check=check),
            ),
            _reports.WorkflowReadinessPlan(
                "object_store_range",
                self.object_store_range_plan("s3-ranges", check=check),
            ),
            _reports.WorkflowReadinessPlan(
                "object_store_coalesce",
                self.object_store_coalesce_plan("s3-ranges", check=check),
            ),
            _reports.WorkflowReadinessPlan(
                "object_store_schedule",
                self.object_store_schedule_plan("s3-ranges", check=check),
            ),
            _reports.WorkflowReadinessPlan(
                "object_store_checkpoint_retry",
                self.object_store_checkpoint_retry_plan("ready", check=check),
            ),
            _reports.WorkflowReadinessPlan(
                "object_store_commit",
                self.object_store_commit_plan("ready", check=check),
            ),
            *(
                _reports.WorkflowReadinessPlan(
                    f"remote_input_{name}",
                    self.input_plan(uri, check=check),
                )
                for name, uri in remote_items
            ),
        )
        evidence = (
            _reports.WorkflowReadinessPlan(
                "migration_capabilities",
                self.capabilities("migration", check=check),
            ),
            _reports.WorkflowReadinessPlan(
                "correctness_plan",
                self.correctness_plan(check=check),
            ),
            _reports.WorkflowReadinessPlan(
                "benchmark_claim_evidence",
                self.benchmark_claim_evidence_plan("foundation", check=check),
            ),
            _reports.WorkflowReadinessPlan(
                "world_class_sufficiency",
                self.world_class_sufficiency_plan(check=check),
            ),
        )
        return _reports.WorkflowReadinessSmokeReport(
            output_commit=output_commit,
            table_remote=table_remote,
            evidence=evidence,
        )

    def input_adapters(self, *, check: bool = True) -> OutputEnvelope:
        """Return the universal input adapter registry snapshot."""

        return self.run(["input-adapters"], check=check)

    def extension_registry(
        self,
        *,
        manifest_dir: str | None = None,
        check: bool = True,
    ) -> OutputEnvelope:
        """Return the side-effect-free extension registry snapshot."""

        if manifest_dir is not None:
            return self.run(
                ["extension-registry", "--manifest-dir", manifest_dir],
                check=check,
            )
        return self.run(["extension-registry"], check=check)

    def extension_inspect(
        self,
        extension_id: str | None = None,
        *,
        manifest_path: str | None = None,
        check: bool = True,
    ) -> OutputEnvelope:
        """Inspect extension manifest metadata without loading extension code."""

        if manifest_path is not None:
            return self.run(["extension-inspect", "--manifest", manifest_path], check=check)
        if extension_id is None:
            raise ValueError("extension_id or manifest_path is required")
        return self.run(["extension-inspect", extension_id], check=check)

    def udf_runtime_plan(
        self,
        runtime: str = "unknown",
        *,
        check: bool = True,
    ) -> OutputEnvelope:
        """Return UDF runtime posture, including the admitted built-in fixture."""

        return self.run(["udf-runtime-plan", runtime], check=check)

    def udf_registry(self, *, check: bool = True) -> OutputEnvelope:
        """Return the typed UDF registry without executing user UDF code."""

        return self.run(["udf-registry"], check=check)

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

        if isinstance(values, str):
            encoded_values = values
        else:
            encoded_values = ",".join("null" if value is None else str(value) for value in values)
        return self.run(["udf-local-scalar-fixture-smoke", encoded_values, *resource_command_args(allocation)], check=check)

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

        if isinstance(texts, str):
            encoded_texts = texts
        else:
            encoded_texts = ";".join(str(text) for text in texts)
        command: list[CommandPart] = ["embedding-vector-local-fixture-smoke", encoded_texts]
        if query is not None:
            command.extend(["--query", query])
        command.extend(resource_command_args(allocation))
        return self.run(command, check=check)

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

        command: list[CommandPart] = [
            "sqlite-local-import-export-smoke",
            str(database_path),
            "--table",
            table,
            "--export-jsonl",
            str(export_jsonl),
            "--roundtrip-db",
            str(roundtrip_db),
        ]
        if order_by is not None:
            command.extend(["--order-by", order_by])
        if allow_overwrite:
            command.append("--allow-overwrite")
        command.extend(resource_command_args(allocation))
        return self.run(command, check=check)

    def input_plan(
        self,
        dataset_uri: str | os.PathLike[str],
        *,
        source_format: str | None = None,
        check: bool = True,
    ) -> OutputEnvelope:
        """Return a side-effect-free universal input plan for a dataset URI."""

        command: list[CommandPart] = ["input-plan", str(dataset_uri)]
        if source_format is not None:
            command.extend(["--source-format", str(source_format)])
        return self.run(command, check=check)

    def compatibility_source_smoke(
        self,
        sources: Mapping[str, str | os.PathLike[str]] | None = None,
        *,
        check: bool = True,
    ) -> _reports.CompatibilitySourceSmokeReport:
        """Plan compatibility file sources without reading, writing, or materializing data."""

        source_items = _compatibility_source_items(sources)
        return _reports.CompatibilitySourceSmokeReport(
            input_adapters=self.input_adapters(check=check),
            native_io_envelope=self.native_io_envelope_plan(check=check),
            sources=tuple(
                _reports.CompatibilitySourcePlan(
                    source_name=name,
                    dataset_uri=str(uri),
                    plan=self.input_plan(uri, check=check),
                )
                for name, uri in source_items
            ),
        )

    def vortex_input_plan(
        self, dataset_uri: str | os.PathLike[str], *, check: bool = True
    ) -> OutputEnvelope:
        """Return a side-effect-free native Vortex input planning envelope."""

        return self.run(["vortex-input-plan", str(dataset_uri)], check=check)

    def vortex_read_plan(
        self, dataset_uri: str | os.PathLike[str], *, check: bool = True
    ) -> OutputEnvelope:
        """Return a side-effect-free native Vortex read planning envelope."""

        return self.run(["vortex-read-plan", str(dataset_uri)], check=check)

    def smoke_check(self, *, check: bool = True) -> _reports.PythonClientSmokeReport:
        """Run no-dataset commands that verify the Python client can reach ShardLoom."""

        binary_command = tuple(self._binary_parts())
        return _reports.PythonClientSmokeReport(
            binary_command=binary_command,
            python_package_version=__version__,
            platform=platform.platform(),
            status=self.status(check=check),
            python_capabilities=self.capabilities("python", check=check),
            deployment_capabilities=self.capabilities("deployment", check=check),
            input_adapters=self.input_adapters(check=check),
        )

    def binary_command(self) -> tuple[str, ...]:
        """Resolve the CLI binary command without running a ShardLoom command."""

        return tuple(self._binary_parts())

    def run(self, args: Sequence[CommandPart], *, check: bool = True) -> OutputEnvelope:
        """Invoke a ShardLoom CLI command with JSON output enabled."""

        self._ensure_open()
        if any(str(arg) == "--float-policy" or str(arg).startswith("--float-policy=") for arg in args):
            raise ValueError("--float-policy is fixed by the ShardLoomClient configuration")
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
        command = self._command(args)
        redacted_command = _redact_command_for_error(command)
        try:
            with self._native_backend_lock:
                self._ensure_open()
                process = subprocess.Popen(
                    command, cwd=self._cwd, env=self._effective_env(), text=True,
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                )
                self._active_processes.add(process)
        except FileNotFoundError as exc:
            raise ShardLoomBinaryNotFoundError(
                "ShardLoom CLI binary was not found while running "
                f"{command[0]!r}. Install the ShardLoom CLI package, put "
                "`shardloom` on PATH, or set SHARDLOOM_BIN to a valid binary."
            ) from exc
        try:
            try:
                stdout, stderr = process.communicate(timeout=self._timeout)
            except subprocess.TimeoutExpired as error:
                process.kill()
                process.communicate()
                raise ShardLoomTimeoutError(
                    redacted_command, self._timeout, error.output, error.stderr,
                ) from error
            except BaseException:
                # KeyboardInterrupt, cancellation and communication failures
                # must not leave a detached child running an output operation.
                if process.poll() is None:
                    process.kill()
                process.communicate()
                raise
            self._check_process_cancelled(process, redacted_command)
            envelope = self._parse_stdout(stdout, redacted_command)
            if check and (process.returncode != 0 or envelope.is_error):
                raise ShardLoomCommandError(redacted_command, process.returncode, envelope, stderr)
            return envelope
        finally:
            self._release_process(process)
            for pipe in (process.stdout, process.stderr):
                if pipe is not None:
                    pipe.close()

    def _run_worker(
        self, args: Sequence[CommandPart], *, check: bool = True
    ) -> OutputEnvelope:
        command_args = self._command_args(args)
        redacted_command = _redact_command_for_error(
            [*self._binary_parts(), *command_args]
        )
        with self._worker_lock:
            self._ensure_open()
            process = self._ensure_worker()
            if process.stdin is None or process.stdout is None:
                self._worker_disabled = True
                raise _ShardLoomWorkerStartupError("worker pipes were not available")
            request = json.dumps({"args": command_args}, separators=(",", ":"))
            deadline = (
                time.monotonic() + self._timeout
                if self._timeout is not None and os.name != "nt"
                else None
            )
            try:
                self._register_process(process)
                try:
                    # From this point on the request may have reached the engine.
                    # A missing response never authorizes replay, even on call one.
                    self._write_worker_request(process, request + "\n", redacted_command, deadline)
                    response_line = self._read_worker_response_line(process, redacted_command, deadline)
                    self._check_process_cancelled(process, redacted_command)
                    if not response_line:
                        raise ShardLoomProtocolError(
                            "ShardLoom worker exited without a response; execution may have begun. No request was replayed."
                        )
                    envelope = self._parse_stdout(response_line, redacted_command)
                    expected_command = command_args[0] if command_args else ""
                    if expected_command and envelope.command == "python-worker":
                        raise ShardLoomProtocolError(
                            "ShardLoom worker returned a startup envelope instead of the requested command; no request was replayed. "
                            "For an older CLI, explicitly configure use_persistent_worker=False."
                        )
                except ShardLoomTimeoutError:
                    # The compatibility timeout also inherits OSError through
                    # TimeoutError; preserve its type and structured diagnostic.
                    raise
                except (BrokenPipeError, OSError, ValueError) as exc:
                    self._check_process_cancelled(process, redacted_command)
                    raise ShardLoomProtocolError(
                        "ShardLoom worker communication failed after request admission; no request was replayed."
                    ) from exc
                if check and envelope.is_error:
                    raise ShardLoomCommandError(redacted_command, 2, envelope, "")
                return envelope
            except BaseException:
                self._close_worker()
                raise
            finally:
                self._release_process(process)

    def _write_worker_request(
        self,
        process: subprocess.Popen[str],
        payload: str,
        redacted_command: Sequence[str],
        deadline: float | None,
    ) -> None:
        if process.stdin is None:
            return
        if deadline is None:
            process.stdin.write(payload)
            process.stdin.flush()
            return
        self._write_worker_request_with_timeout(process, payload, redacted_command, deadline)

    def _write_worker_request_with_timeout(
        self,
        process: subprocess.Popen[str],
        payload: str,
        redacted_command: Sequence[str],
        deadline: float,
    ) -> None:
        if process.stdin is None:
            return
        fd = process.stdin.fileno()
        data = payload.encode("utf-8")
        view = memoryview(data)
        offset = 0
        selector = selectors.DefaultSelector()
        previous_blocking = os.get_blocking(fd)
        timed_out = False
        try:
            os.set_blocking(fd, False)
            selector.register(fd, selectors.EVENT_WRITE)
            while offset < len(view):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    timed_out = True
                    raise ShardLoomTimeoutError(redacted_command, self._timeout)
                try:
                    written = os.write(fd, view[offset:])
                except BlockingIOError:
                    written = 0
                if written:
                    offset += written
                    continue
                events = selector.select(remaining)
                if not events:
                    timed_out = True
                    raise ShardLoomTimeoutError(redacted_command, self._timeout)
        finally:
            selector.close()
            try:
                os.set_blocking(fd, previous_blocking)
            except OSError:
                pass
            if timed_out:
                self._close_worker()

    def _read_worker_response_line(
        self,
        process: subprocess.Popen[str],
        redacted_command: Sequence[str],
        deadline: float | None,
    ) -> str:
        if process.stdout is None:
            return ""
        if deadline is None:
            buffered_line = self._pop_worker_stdout_buffered_line()
            if buffered_line is not None:
                return buffered_line
            if self._worker_stdout_buffer:
                prefix = self._decode_worker_stdout(self._worker_stdout_buffer)
                self._worker_stdout_buffer = b""
                return prefix + process.stdout.readline()
            return process.stdout.readline()
        return self._read_worker_response_line_with_timeout(
            process,
            redacted_command,
            deadline,
        )

    def _read_worker_response_line_with_timeout(
        self,
        process: subprocess.Popen[str],
        redacted_command: Sequence[str],
        deadline: float,
    ) -> str:
        selector = selectors.DefaultSelector()
        try:
            if process.stdout is None:
                return ""
            selector.register(process.stdout, selectors.EVENT_READ)
            while True:
                buffered_line = self._pop_worker_stdout_buffered_line()
                if buffered_line is not None:
                    return buffered_line
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    self._close_worker()
                    raise ShardLoomTimeoutError(redacted_command, self._timeout)
                events = selector.select(remaining)
                if not events:
                    self._close_worker()
                    raise ShardLoomTimeoutError(redacted_command, self._timeout)
                chunk = os.read(process.stdout.fileno(), 8192)
                if not chunk:
                    if self._worker_stdout_buffer:
                        line = self._decode_worker_stdout(self._worker_stdout_buffer)
                        self._worker_stdout_buffer = b""
                        return line
                    return ""
                self._worker_stdout_buffer += chunk
        finally:
            selector.close()

    def _pop_worker_stdout_buffered_line(self) -> str | None:
        if not self._worker_stdout_buffer:
            return None
        line, separator, remainder = self._worker_stdout_buffer.partition(b"\n")
        if not separator:
            return None
        self._worker_stdout_buffer = remainder
        return self._decode_worker_stdout(line + separator)

    @staticmethod
    def _decode_worker_stdout(chunk: bytes) -> str:
        return chunk.decode("utf-8")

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

    def _ensure_worker(self) -> subprocess.Popen[str]:
        if self._worker_process is not None and self._worker_process.poll() is None:
            return self._worker_process
        command = self._binary_parts()
        command.append("python-worker")
        try:
            self._worker_process = subprocess.Popen(
                command,
                cwd=self._cwd,
                env=self._effective_env(),
                text=True,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                bufsize=1,
            )
        except FileNotFoundError as exc:
            raise ShardLoomBinaryNotFoundError(
                "ShardLoom CLI binary was not found while starting the "
                "persistent Python worker. Install the ShardLoom CLI package, "
                "put `shardloom` on PATH, or set SHARDLOOM_BIN to a valid binary."
            ) from exc
        except OSError as exc:
            raise _ShardLoomWorkerStartupError(
                f"ShardLoom persistent worker could not be started: {exc}"
            ) from exc
        self._worker_stdout_buffer = b""
        return self._worker_process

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


def _source_bindings_command_arg(
    source_bindings: Mapping[str, Mapping[str, object]] | None,
) -> str | None:
    if source_bindings is None:
        return None
    if not isinstance(source_bindings, Mapping):
        raise TypeError("source_bindings must be a mapping")
    if not source_bindings:
        return None
    if len(source_bindings) > 128:
        raise ValueError("source_bindings must contain at most 128 entries")

    normalized: dict[str, dict[str, object]] = {}
    for uri, binding in source_bindings.items():
        if not isinstance(uri, str):
            raise TypeError("source binding URI must be a string")
        if not isinstance(binding, Mapping):
            raise TypeError("each source binding must be a mapping")
        keys = set(binding)
        if keys - {"input_format", "source_schema", "memory_input", "table_snapshot"} or "input_format" not in keys:
            raise ValueError(
                "each source binding requires input_format and optional source_schema, memory_input or table_snapshot"
            )
        input_format = binding["input_format"]
        if not isinstance(input_format, str) or not input_format.strip():
            raise ValueError("source binding input_format must be a non-empty string")
        entry: dict[str, object] = {"input_format": input_format}
        if "table_snapshot" in binding:
            selection = binding["table_snapshot"]
            if input_format not in {"iceberg", "delta", "hudi"} or not isinstance(selection, Mapping):
                raise ValueError("table_snapshot requires an Iceberg, Delta or Hudi selection mapping")
            if set(selection) - {"snapshot_id", "version", "instant"}:
                raise ValueError("unknown table snapshot selector")
            entry["table_snapshot"] = dict(selection)
        schema_arg = _schema_command_arg(binding.get("source_schema"))
        if schema_arg is not None:
            entry["source_schema"] = schema_arg
        memory_input = binding.get("memory_input")
        if input_format == "memory":
            if not uri.startswith("memory://") or schema_arg is not None or not isinstance(memory_input, Mapping):
                raise ValueError("memory sources require a memory URI and a typed memory_input declaration")
            entry["memory_input"] = dict(memory_input)
        elif memory_input is not None:
            raise ValueError("memory_input cannot be attached to a file source")
        normalized[uri] = entry

    value = json.dumps(normalized, separators=(",", ":"), ensure_ascii=False)
    limit = 8 * 1024 * 1024 if any("memory_input" in entry for entry in normalized.values()) else 256 * 1024
    if len(value.encode("utf-8")) > limit:
        raise ValueError(f"serialized source_bindings exceed the {limit}-byte input bound")
    return value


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


def _compatibility_source_items(
    sources: Mapping[str, str | os.PathLike[str]] | None,
) -> tuple[tuple[str, str | os.PathLike[str]], ...]:
    if sources is None:
        return DEFAULT_COMPATIBILITY_SOURCE_SMOKE_INPUTS
    if not sources:
        raise ValueError("sources must not be empty")
    items = tuple((str(name), uri) for name, uri in sources.items())
    if any(name.strip() == "" for name, _ in items):
        raise ValueError("source names must not be empty")
    return items


def _workflow_remote_source_items(
    sources: Mapping[str, str | os.PathLike[str]] | None,
) -> tuple[tuple[str, str | os.PathLike[str]], ...]:
    if sources is None:
        return DEFAULT_WORKFLOW_READINESS_REMOTE_SOURCES
    if not sources:
        raise ValueError("remote_sources must not be empty")
    items = tuple((str(name), uri) for name, uri in sources.items())
    if any(name.strip() == "" for name, _ in items):
        raise ValueError("remote source names must not be empty")
    return items


def _signals_arg(signals: str | Sequence[str]) -> str:
    if isinstance(signals, str):
        value = signals
    else:
        values = [str(signal).strip() for signal in signals]
        if not values:
            raise ValueError("signals must not be empty")
        value = ",".join(values)
    if value.strip() == "":
        raise ValueError("signals must not be empty")
    if any(part.strip() == "" for part in value.split(",")):
        raise ValueError("signals must not contain empty tokens")
    return value


def _columns_arg(columns: str | Sequence[str]) -> str:
    if isinstance(columns, str):
        value = columns
    else:
        values = [str(column) for column in columns]
        if not values:
            raise ValueError("columns must not be empty")
        value = ",".join(values)
    if value.strip() == "":
        raise ValueError("columns must not be empty")
    return value


def _append_resource_execution_args(
    args: list[str],
    *,
    option: str,
    enabled: bool,
    memory_gb: int | None,
    max_parallelism: int | None,
    memory_bytes: int | None = None,
    resources: ExecutionResources | None = None,
) -> None:
    if enabled:
        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources,
        )
        args.append(option)
        args.extend(resource_command_args(allocation))
        return
    if any(value is not None for value in (memory_gb, memory_bytes, max_parallelism, resources)):
        raise ValueError(
            "memory_gb and max_parallelism require explicit local execution"
        )


def _append_public_vortex_payload_args(
    args: list[CommandPart],
    *,
    native_vortex_operation_family: str | None,
    native_vortex_right_input: str | os.PathLike[str] | None,
    vortex_primitive: str | None,
    vortex_predicate: str | None,
    vortex_columns: str | Sequence[str] | None,
    vortex_source_order_limit: int | None,
    vortex_sample_seed: int | None,
    vortex_sample_fraction: float | None,
    vortex_sample_replacement: bool,
    vortex_sample_weight_column: str | None,
    vortex_duplicate_keep: str | None,
    vortex_deduplicate_key_columns: str | Sequence[str] | None,
    vortex_expression_projection: str | None,
    vortex_melt_projection: str | None,
    vortex_explode_projection: str | None,
    vortex_pivot_projection: str | None,
    vortex_rolling_window: str | None,
    vortex_sort_rows: str | None,
    vortex_aggregate: str | None,
    resources: ExecutionResources | None,
    spill: Mapping[str, object] | str | None = None,
) -> None:
    if spill is not None:
        args.extend(["--spill", json.dumps(dict(spill)) if isinstance(spill, Mapping) else spill])
    if native_vortex_operation_family is not None:
        args.extend(["--native-vortex-operation-family", native_vortex_operation_family])
    if native_vortex_right_input is not None:
        args.extend(["--native-vortex-right-input", str(native_vortex_right_input)])
    if vortex_primitive is not None:
        args.extend(["--vortex-primitive", vortex_primitive])
    if vortex_predicate is not None:
        args.extend(["--vortex-predicate", vortex_predicate])
    if vortex_columns is not None:
        args.extend(["--vortex-columns", _columns_arg(vortex_columns)])
    if vortex_source_order_limit is not None:
        args.extend(
            [
                "--vortex-source-order-limit",
                str(_positive_int("vortex_source_order_limit", vortex_source_order_limit)),
            ]
        )
    if vortex_sample_seed is not None:
        args.extend(
            [
                "--vortex-sample-seed",
                str(_non_negative_int("vortex_sample_seed", vortex_sample_seed)),
            ]
        )
    if vortex_sample_fraction is not None:
        args.extend(
            [
                "--vortex-sample-fraction",
                _sample_fraction_arg(vortex_sample_fraction),
            ]
        )
    if vortex_sample_replacement:
        args.append("--vortex-sample-replacement")
    if vortex_sample_weight_column is not None:
        column = str(vortex_sample_weight_column).strip()
        if not column:
            raise ValueError("vortex_sample_weight_column must not be empty")
        args.extend(["--vortex-sample-weight-column", column])
    if vortex_duplicate_keep is not None:
        args.extend(["--vortex-duplicate-keep", _duplicate_keep_arg(vortex_duplicate_keep)])
    if vortex_deduplicate_key_columns is not None:
        args.extend(
            [
                "--vortex-deduplicate-key-columns",
                _columns_arg(vortex_deduplicate_key_columns),
            ]
        )
    if vortex_expression_projection is not None:
        payload = str(vortex_expression_projection).strip()
        if not payload:
            raise ValueError("vortex_expression_projection must not be empty")
        args.extend(["--vortex-expression-projection", payload])
    if vortex_melt_projection is not None:
        payload = str(vortex_melt_projection).strip()
        if not payload:
            raise ValueError("vortex_melt_projection must not be empty")
        args.extend(["--vortex-melt-projection", payload])
    if vortex_explode_projection is not None:
        payload = str(vortex_explode_projection).strip()
        if not payload:
            raise ValueError("vortex_explode_projection must not be empty")
        args.extend(["--vortex-explode-projection", payload])
    if vortex_pivot_projection is not None:
        payload = str(vortex_pivot_projection).strip()
        if not payload:
            raise ValueError("vortex_pivot_projection must not be empty")
        args.extend(["--vortex-pivot-projection", payload])
    if vortex_rolling_window is not None:
        payload = str(vortex_rolling_window).strip()
        if not payload:
            raise ValueError("vortex_rolling_window must not be empty")
        args.extend(["--vortex-rolling-window", payload])
    if vortex_sort_rows is not None:
        payload = str(vortex_sort_rows).strip()
        if not payload:
            raise ValueError("vortex_sort_rows must not be empty")
        args.extend(["--vortex-sort-rows", payload])
    if vortex_aggregate is not None:
        payload = str(vortex_aggregate).strip()
        if not payload:
            raise ValueError("vortex_aggregate must not be empty")
        args.extend(["--vortex-aggregate", payload])
    args.extend(resource_command_args(resources))


def _positive_int(name: str, value: int) -> int:
    if value < 1:
        raise ValueError(f"{name} must be >= 1")
    return value


def _non_negative_int(name: str, value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an integer")
    if value < 0:
        raise ValueError(f"{name} must be >= 0")
    return value


def _sample_fraction_arg(value: float) -> str:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError("vortex_sample_fraction must be numeric")
    parsed = float(value)
    if not math.isfinite(parsed) or parsed <= 0 or parsed > 1:
        raise ValueError("vortex_sample_fraction must be finite and in the range (0, 1]")
    return f"{parsed:.12g}"


def _duplicate_keep_arg(value: str) -> str:
    normalized = str(value).strip().lower().replace("_", "-")
    if normalized in {"first", "last"}:
        return normalized
    if normalized in {"false", "all", "none"}:
        return "false"
    raise ValueError("vortex_duplicate_keep must be 'first', 'last', or False")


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
    raw = platform.system().strip().lower()
    if raw == "darwin":
        return "macos"
    if raw.startswith("msys") or raw.startswith("mingw") or raw == "windows":
        return "windows"
    return raw or "unknown"


def _normalized_bundled_cli_arch_tag() -> str:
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
    from ._client_reports import *  # noqa: F403

__getattr__, __dir__, __all__ = _deferred_exports(
    globals(), dict.fromkeys(_reports._OWNERS, "_client_reports")
)
