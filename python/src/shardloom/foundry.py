# SPDX-License-Identifier: Apache-2.0
"""Optional thin native Foundry integration adapter for ShardLoom.

Foundry hosts the job, supplies authorized input handles and transaction bounds,
and owns platform dataset/Iceberg publication. ShardLoom owns query planning,
native columnar execution, explicit resource accounting, scratch/spill bounds,
and no-fallback verification.

Importing this module does not import ``pyarrow``, ``numpy``, ``pandas``,
``shardloom._native``, or any Foundry SDK, and does not read environment
variables or probe filesystems.

Local execution via duck-typed test handles does NOT constitute live Foundry
enrollment certification. Any report emitted locally sets
``live_foundry_enrollment_proved=False`` and ``claim_gate_status="not_claim_grade"``.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
import inspect
import os
from pathlib import Path
import re
import shutil
import tempfile
import time
from types import MappingProxyType
from typing import Any

from ._compat import dataclass
from ._foundry_checkpoint import INCREMENTAL_STATE_SCHEMA_VERSION, IncrementalCheckpointStore
from ._workflow_io import _LOCAL_FORMATS
from .errors import NO_FALLBACK_REASON, ShardLoomError
from ._foundry_resources import FoundryResourceProfile, JobResources, map_foundry_resources
from .models import Diagnostic, FallbackStatus

REPORT_SCHEMA_VERSION = "shardloom.foundry_native_transform_report.v1"

_SAFE_SQL_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z_0-9]*$")
_SECRET_ASSIGNMENT_RE = re.compile(
    r"(?i)(\b(?:bearer\s+|authorization:\s*bearer\s+|"
    r"(?:access_)?token|secret|password|api_key|aws_secret_access_key|"
    r"foundry_token|client_secret)\s*[:=]\s*)([^\s,;\"']+)"
)
_BEARER_RE = re.compile(r"(?i)(\bbearer\s+)([A-Za-z0-9._\-+/=]+)")
_URL_USERINFO_RE = re.compile(r"(https?://)([^:@/\s]+):([^@/\s]+)@")

_ALLOWED_RESOURCE_KINDS = frozenset({"foundry_dataset", "foundry_managed_iceberg"})
_UNSUPPORTED_EXTERNAL_RESOURCE_KINDS = frozenset(
    {
        "virtual_table",
        "external_virtual_table",
        "external_pushdown",
        "snowflake",
        "databricks",
        "bigquery",
        "external_compute",
    }
)
_ALLOWED_READ_MODES = frozenset({"current", "added", "previous"})
_ALLOWED_WRITE_MODES = frozenset({"replace", "snapshot", "append"})
_ALLOWED_READ_STRATEGIES = frozenset({"auto", "staged_path", "filesystem", "arrow"})
_ALLOWED_OUTPUT_FORMATS = frozenset({"parquet", "vortex"})
_EXACT_SAFE_INT_LIMIT = 1 << 53

# Share the file adapters with ordinary SQL and DataFrame declarations.
_FILE_FORMATS = frozenset(_LOCAL_FORMATS.values()) - {"ndjson"}
_FORMAT_EXTENSIONS = {"parquet": ".parquet", "vortex": ".vortex"}
_IGNORED_MARKER_NAMES = frozenset(
    {
        "_success",
        "_temporary",
        "_metadata",
        "_common_metadata",
        "_dataset_metadata.json",
        ".ds_store",
    }
)


class FoundryRoute:
    """Canonical Foundry integration routes from the October 25 / November 8 plan."""

    SINGLE_NODE_NATIVE_TRANSFORM = "single_node_native_transform"
    BYOC_TRANSFORM = "byoc_transform"
    EXTERNAL_NATIVE_WORKER = "external_native_worker"
    COMPUTE_MODULE = "compute_module"

    ALL = frozenset(
        {
            SINGLE_NODE_NATIVE_TRANSFORM,
            BYOC_TRANSFORM,
            EXTERNAL_NATIVE_WORKER,
            COMPUTE_MODULE,
        }
    )


def redact_sensitive_text(text: str) -> str:
    """Redact credentials, bearer tokens, and URL secrets from text."""

    redacted = _URL_USERINFO_RE.sub(r"\1***:***@", text)
    redacted = _SECRET_ASSIGNMENT_RE.sub(r"\1[REDACTED]", redacted)
    redacted = _BEARER_RE.sub(r"\1[REDACTED]", redacted)
    return redacted


class FoundryAdapterError(ShardLoomError, RuntimeError):
    """Explicit error raised by the ShardLoom Foundry adapter (no fallback)."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        suggested_next_step: str = "Inspect the Foundry input/output contract and retry.",
        category: str = "configuration",
    ) -> None:
        safe_message = redact_sensitive_text(message)
        super().__init__(safe_message)
        self.code = code
        self.fallback_attempted = False
        self.external_engine_invoked = False
        self.fallback = FallbackStatus(
            attempted=False,
            allowed=False,
            engine=None,
            reason=NO_FALLBACK_REASON,
        )
        self.diagnostics = (
            Diagnostic(
                code=code,
                severity="error",
                category=category,
                message=safe_message,
                feature="foundry_adapter",
                reason=safe_message,
                suggested_next_step=suggested_next_step,
                fallback=self.fallback,
            ),
        )


class FoundryBoundaryError(FoundryAdapterError):
    """Explicit unsupported, security, or platform-boundary rejection."""


def _validate_resource_kind(resource_kind: str) -> str:
    normalized = str(resource_kind).strip().lower()
    if normalized in _UNSUPPORTED_EXTERNAL_RESOURCE_KINDS:
        raise FoundryBoundaryError(
            "SL_FOUNDRY_UNSUPPORTED_RESOURCE",
            f"resource_kind={normalized!r} represents an external table/pushdown boundary, "
            "not ShardLoom-native execution; materialize or stage data first",
            suggested_next_step=(
                "Use an authorized 'foundry_dataset' or 'foundry_managed_iceberg' handle."
            ),
        )
    if normalized not in _ALLOWED_RESOURCE_KINDS:
        raise FoundryBoundaryError(
            "SL_FOUNDRY_INVALID_RESOURCE",
            f"unsupported Foundry resource_kind={resource_kind!r}; expected one of {sorted(_ALLOWED_RESOURCE_KINDS)}",
        )
    return normalized


def _validate_alias(alias: str) -> str:
    if not isinstance(alias, str) or _SAFE_SQL_IDENTIFIER_RE.fullmatch(alias) is None:
        raise FoundryBoundaryError(
            "SL_FOUNDRY_INVALID_ALIAS",
            f"input alias {alias!r} must be a valid SQL identifier",
        )
    return alias.lower()


@dataclass(frozen=True, slots=True)
class FoundryInputSpec:
    """Bind a host view, optionally requiring a matching identity from the handle.

    A snapshot pin checks the resolved view. The host selects that view and
    applies deletes. For a previous read, a pin requires previous_snapshot_id.
    """

    alias: str
    handle: Any
    resource_kind: str = "foundry_dataset"
    input_format: str | None = None
    read_mode: str = "current"
    read_strategy: str = "auto"
    schema: Mapping[str, object] | None = None
    rid: str | None = None
    branch: str | None = None
    transaction_rid: str | None = None
    snapshot_id: str | int | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "alias", _validate_alias(self.alias))
        object.__setattr__(self, "resource_kind", _validate_resource_kind(self.resource_kind))
        mode = str(self.read_mode).strip().lower()
        if mode == "changelog":
            raise FoundryBoundaryError(
                "SL_FOUNDRY_UNSUPPORTED_READ_MODE",
                "changelog incremental read_mode is not supported on single-node Foundry/Iceberg handles; "
                "use explicit 'current', 'added', or 'previous' read modes",
                suggested_next_step="Switch read_mode to 'current', 'added', or 'previous'.",
            )
        if mode not in _ALLOWED_READ_MODES:
            raise FoundryBoundaryError(
                "SL_FOUNDRY_INVALID_READ_MODE",
                f"invalid read_mode={self.read_mode!r}; expected one of {sorted(_ALLOWED_READ_MODES)}",
            )
        object.__setattr__(self, "read_mode", mode)

        strategy = str(self.read_strategy).strip().lower()
        if strategy not in _ALLOWED_READ_STRATEGIES:
            raise FoundryBoundaryError(
                "SL_FOUNDRY_INVALID_READ_STRATEGY",
                f"invalid read_strategy={self.read_strategy!r}; expected one of {sorted(_ALLOWED_READ_STRATEGIES)}",
            )
        object.__setattr__(self, "read_strategy", strategy)

        if self.input_format is not None:
            fmt = str(self.input_format).strip().lower().replace("_", "-")
            if fmt == "ndjson":
                fmt = "jsonl"
            if fmt not in _FILE_FORMATS:
                raise FoundryBoundaryError(
                    "SL_FOUNDRY_INVALID_FORMAT",
                    f"unsupported input_format={self.input_format!r}",
                )
            object.__setattr__(self, "input_format", fmt)
        if self.schema is not None:
            if not isinstance(self.schema, Mapping):
                raise TypeError("input schema must be a mapping")
            # Keep text-reader spellings intact. Structured Arrow types must
            # also be independent of caller-owned nested mappings and lists.
            fields = dict(self.schema)
            if any(type(name) is not str or not name for name in fields):
                raise ValueError("input field names must be nonempty strings")
            if any(type(value) is not str for value in fields.values()):
                from ._input_schema import normalize_schema

                fields = dict(normalize_schema(fields))
            object.__setattr__(self, "schema", MappingProxyType(fields))


@dataclass(frozen=True, slots=True)
class FoundryOutputSpec:
    """Declared Foundry output handle (LightweightOutput, TableOutput, or IcebergOutput)."""

    handle: Any
    output_format: str = "parquet"
    write_mode: str = "replace"
    resource_kind: str = "foundry_dataset"
    rid: str | None = None
    branch: str | None = None
    transaction_rid: str | None = None
    target_filename: str | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "resource_kind", _validate_resource_kind(self.resource_kind))
        fmt = str(self.output_format).strip().lower().replace("_", "-")
        if fmt not in _ALLOWED_OUTPUT_FORMATS:
            raise FoundryBoundaryError(
                "SL_FOUNDRY_UNSUPPORTED_OUTPUT_FORMAT",
                f"unsupported Foundry output_format={self.output_format!r}; "
                f"expected one of {sorted(_ALLOWED_OUTPUT_FORMATS)}",
            )
        object.__setattr__(self, "output_format", fmt)

        mode = str(self.write_mode).strip().lower()
        if mode == "changelog":
            raise FoundryBoundaryError(
                "SL_FOUNDRY_UNSUPPORTED_WRITE_MODE",
                "changelog incremental write_mode is unavailable for Foundry single-node/Iceberg transforms; "
                "use 'replace', 'snapshot', or 'append'",
            )
        if mode not in _ALLOWED_WRITE_MODES:
            raise FoundryBoundaryError(
                "SL_FOUNDRY_INVALID_WRITE_MODE",
                f"invalid write_mode={self.write_mode!r}; expected one of {sorted(_ALLOWED_WRITE_MODES)}",
            )
        object.__setattr__(self, "write_mode", mode)
        if fmt == "vortex" and self.resource_kind == "foundry_managed_iceberg":
            raise FoundryBoundaryError(
                "SL_FOUNDRY_UNSUPPORTED_OUTPUT_FORMAT",
                "managed tables require tabular output. Use a declared dataset for Vortex files.",
            )
        name = self.target_filename
        if name is not None and (
            not isinstance(name, str) or not name or "/" in name or "\\" in name or ":" in name
            or "\0" in name or _is_ignored_entry(name)
            or Path(name).suffix.lower() != _FORMAT_EXTENSIONS[fmt]
        ):
            raise FoundryBoundaryError(
                "SL_FOUNDRY_INVALID_PATH", "output filename must be a single visible file of the declared format"
            )


@dataclass(frozen=True, slots=True)
class BoundFoundryInput:
    """Bound lazy ShardLoom relation alongside verified Foundry provenance metadata."""

    alias: str
    frame: Any
    resource_kind: str
    read_mode: str
    read_strategy: str
    input_format: str
    physical_file_count: int
    logical_relation_bound: bool
    materialization_boundary: str
    rid: str | None
    branch: str | None
    transaction_rid: str | None
    start_transaction_rid: str | None
    snapshot_id: str | int | None

    def metadata_dict(self) -> dict[str, Any]:
        return {
            "alias": self.alias,
            "resource_kind": self.resource_kind,
            "read_mode": self.read_mode,
            "read_strategy": self.read_strategy,
            "input_format": self.input_format,
            "physical_file_count": self.physical_file_count,
            "logical_relation_bound": self.logical_relation_bound,
            "materialization_boundary": self.materialization_boundary,
            "rid": self.rid,
            "branch": self.branch,
            "transaction_rid": self.transaction_rid,
            "start_transaction_rid": self.start_transaction_rid,
            "snapshot_id": self.snapshot_id,
        }


def _extract_attr(handle: Any, *names: str) -> Any:
    for name in names:
        attr = getattr(handle, name, None)
        if callable(attr):
            try:
                inspect.signature(attr).bind()
            except (TypeError, ValueError):
                continue
            attr = attr()
        if attr is not None:
            return attr
    return None


def _identity_value(declared: Any, handle: Any, *names: str) -> Any:
    try:
        actual = _extract_attr(handle, *names)
    except Exception as error:
        raise FoundryBoundaryError(
            "SL_FOUNDRY_RESOURCE_UNAVAILABLE", f"cannot resolve declared {names[0]}: {error}",
        ) from None
    # A caller's pin is a constraint on the authorized view. A host that
    # cannot attest it may still supply an ordinary unpinned input.
    snapshot = names[0] in {"snapshot_id", "previous_snapshot_id"}
    for value in (actual, declared):
        if value is None or (snapshot and type(value) is int):
            continue
        if not isinstance(value, str) or not value.strip():
            raise FoundryBoundaryError(
                "SL_FOUNDRY_RESOURCE_MISMATCH", f"invalid {names[0]} on the declared view"
            )
    if declared is not None and (actual is None or str(declared) != str(actual)):
        raise FoundryBoundaryError(
            "SL_FOUNDRY_RESOURCE_MISMATCH", f"the supplied handle cannot confirm the declared {names[0]}"
        )
    return actual


def _resource_identity(spec: FoundryInputSpec | FoundryOutputSpec) -> dict[str, Any]:
    def value(declared: Any, *names: str) -> str | None:
        resolved = _identity_value(declared, spec.handle, *names)
        return str(resolved) if resolved is not None else None

    result = {
        "rid": value(spec.rid, "rid", "dataset_rid", "table_rid"),
        "branch": value(spec.branch, "branch"),
        "transaction_rid": value(spec.transaction_rid, "end_transaction_rid", "transaction_rid"),
    }
    if isinstance(spec, FoundryInputSpec):
        result["start_transaction_rid"] = value(None, "start_transaction_rid")
        # A previous view belongs to the prior build. A handle's current
        # snapshot alone cannot attest which prior generation it returned.
        name = "previous_snapshot_id" if spec.read_mode == "previous" else "snapshot_id"
        result["snapshot_id"] = _identity_value(spec.snapshot_id, spec.handle, name)
    return result


def _is_ignored_entry(name: str) -> bool:
    lowered = name.lower()
    return (
        lowered in _IGNORED_MARKER_NAMES
        or lowered.startswith(".")
        or lowered.startswith("_started_")
        or lowered.startswith("_committed_")
        or lowered.endswith(".crc")
    )


def bind_foundry_input(
    ctx: Any,
    spec: FoundryInputSpec,
    *,
    scratch_dir: Path,
) -> BoundFoundryInput:
    """Bind a Foundry input handle into one logical ShardLoom LazyFrame."""

    if not isinstance(spec, FoundryInputSpec):
        raise TypeError("spec must be a FoundryInputSpec")
    from ._foundry_inputs import bind

    return bind(ctx, spec, scratch_dir)


@dataclass(frozen=True, slots=True)
class FoundryPublishedOutput:
    """Delivery summary distinguishing handoff to the host from an explicit commit."""

    resource_kind: str
    output_format: str
    write_mode: str
    row_count: int
    schema_fields: tuple[tuple[str, str], ...]
    commit_status: str
    general_foundry_tabular_support: bool
    materialization_boundary: str
    action_nanos: int
    engine_nanos: int | None
    publication_nanos: int
    rid: str | None
    branch: str | None
    transaction_rid: str | None

    def as_dict(self) -> dict[str, Any]:
        return {
            "resource_kind": self.resource_kind,
            "output_format": self.output_format,
            "write_mode": self.write_mode,
            "row_count": self.row_count,
            "schema_fields": [
                {"name": name, "type": dtype} for name, dtype in self.schema_fields
            ],
            "commit_status": self.commit_status,
            "materialization_boundary": self.materialization_boundary,
            "general_foundry_tabular_support": self.general_foundry_tabular_support,
            "rid": self.rid,
            "branch": self.branch,
            "transaction_rid": self.transaction_rid,
        }


def publish_foundry_output(
    frame: Any,
    spec: FoundryOutputSpec,
    *,
    scratch_dir: Path,
    check: bool = True,
    expected_rows: int | None = None,
) -> FoundryPublishedOutput:
    """Hand one checked native file or Arrow table to the declared output."""

    if not isinstance(spec, FoundryOutputSpec):
        raise TypeError("spec must be a FoundryOutputSpec")
    from ._foundry_outputs import publish

    return publish(frame, spec, scratch_dir, check, expected_rows)


@dataclass(frozen=True, slots=True)
class FoundryTransformReport:
    """Structured local Foundry transform report with truthful host/engine separation."""

    schema_version: str
    shardloom_version: str
    transport: str
    route: str
    execution_host: str
    query_engine: str
    resource_allocation: dict[str, Any]
    inputs: tuple[dict[str, Any], ...]
    output: dict[str, Any]
    timings_nanos: dict[str, int | None]
    scratch_cleaned: bool
    incremental: dict[str, Any] | None = None
    fallback_attempted: bool = False
    external_engine_invoked: bool = False
    foundry_spark_invoked: bool = False
    foundry_runtime_invoked: bool = False
    foundry_compute_invoked: bool = False
    live_foundry_enrollment_proved: bool = False
    claim_gate_status: str = "not_claim_grade"

    def as_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "schema_version": self.schema_version,
            "shardloom_version": self.shardloom_version,
            "transport": self.transport,
            "route": self.route,
            "execution_host": self.execution_host,
            "query_engine": self.query_engine,
            "resource_allocation": self.resource_allocation,
            "inputs": list(self.inputs),
            "output": self.output,
            "timings_nanos": self.timings_nanos,
            "scratch_cleaned": self.scratch_cleaned,
            "fallback_attempted": self.fallback_attempted,
            "external_engine_invoked": self.external_engine_invoked,
            "foundry_spark_invoked": self.foundry_spark_invoked,
            "foundry_runtime_invoked": self.foundry_runtime_invoked,
            "foundry_compute_invoked": self.foundry_compute_invoked,
            "live_foundry_enrollment_proved": self.live_foundry_enrollment_proved,
            "claim_gate_status": self.claim_gate_status,
        }
        if self.incremental is not None:
            payload["incremental"] = self.incremental
        return payload


def _create_scratch_root(profile: FoundryResourceProfile) -> tuple[Path, Callable[[], None]]:
    if profile.spill_dir is not None:
        profile.spill_dir.mkdir(parents=True, exist_ok=True)
        parent = profile.spill_dir
    else:
        parent = None
    scratch_dir = Path(tempfile.mkdtemp(prefix="shardloom-foundry-job-", dir=parent))
    return scratch_dir, lambda: shutil.rmtree(scratch_dir)


def execute_foundry_transform(
    *,
    inputs: Sequence[FoundryInputSpec],
    output: FoundryOutputSpec,
    resources: FoundryResourceProfile,
    sql: str | None = None,
    transform: Callable[[Any, Mapping[str, Any]], Any] | None = None,
    transport: str = "native",
    route: str = FoundryRoute.SINGLE_NODE_NATIVE_TRANSFORM,
    execution_host: str = "local_foundry_adapter_fixture",
    binary: str | os.PathLike[str] | None = None,
    repo_root: str | os.PathLike[str] | None = None,
    check: bool = True,
) -> FoundryTransformReport:
    """Execute a Foundry transform with one native owner through publication."""

    if transport != "native":
        raise FoundryBoundaryError(
            "SL_FOUNDRY_INVALID_TRANSPORT",
            "a Foundry transform requires a resident native owner to verify the view through publication",
            suggested_next_step="Install the native package and use transport='native'.",
        )
    if route not in FoundryRoute.ALL:
        raise FoundryBoundaryError(
            "SL_FOUNDRY_INVALID_ROUTE",
            f"unknown Foundry route {route!r}; expected one of {sorted(FoundryRoute.ALL)}",
        )
    if (sql is None) == (transform is None):
        raise FoundryBoundaryError(
            "SL_FOUNDRY_INVALID_TRANSFORM",
            "supply exactly one of sql= or transform=",
        )
    inputs = tuple(inputs)
    if not inputs:
        raise FoundryBoundaryError(
            "SL_FOUNDRY_MISSING_INPUTS",
            "at least one FoundryInputSpec is required",
        )
    if not isinstance(resources, FoundryResourceProfile):
        raise TypeError("resources must be a FoundryResourceProfile from map_foundry_resources()")
    if not isinstance(output, FoundryOutputSpec):
        raise TypeError("output must be a FoundryOutputSpec")
    aliases: set[str] = set()
    for spec in inputs:
        if not isinstance(spec, FoundryInputSpec):
            raise TypeError("inputs must contain FoundryInputSpec values")
        if spec.alias in aliases:
            raise FoundryBoundaryError(
                "SL_FOUNDRY_DUPLICATE_ALIAS", f"duplicate input alias {spec.alias!r}",
            )
        aliases.add(spec.alias)

    from . import __version__ as shardloom_version
    from .context import context as open_shardloom_context

    job_start = time.monotonic_ns()
    scratch_dir, cleanup_scratch = _create_scratch_root(resources)
    try:
        job = JobResources(resources, scratch_dir)
        io_start = time.monotonic_ns()
        with open_shardloom_context(
            transport=transport,
            binary=binary,
            repo_root=repo_root,
            resources=resources.execution_resources,
        ) as ctx:
            from ._foundry_inputs import bind_relations
            from ._foundry_outputs import publish
            destination = _resource_identity(output)
            bound_inputs = bind_relations(ctx, inputs, scratch_dir, job)
            relations = {bound.alias: bound.frame for bound in bound_inputs}
            io_nanos = time.monotonic_ns() - io_start

            build_start = time.monotonic_ns()
            if sql is not None:
                result_frame = ctx.sql(sql, relations=relations)
            else:
                result_frame = transform(ctx, relations)  # type: ignore[misc]
            from .query import LazyFrame
            if not isinstance(result_frame, LazyFrame) or result_frame.client is not ctx.client:
                raise FoundryBoundaryError(
                    "SL_FOUNDRY_INVALID_TRANSFORM", "the transform must return a lazy frame from the supplied context"
                )
            build_nanos = time.monotonic_ns() - build_start

            def verify_views() -> None:
                if _resource_identity(output) != destination:
                    raise FoundryBoundaryError(
                        "SL_FOUNDRY_RESOURCE_MISMATCH", "the destination changed during execution"
                    )
                for spec, source in zip(inputs, bound_inputs):
                    if any(getattr(source, k) != v for k, v in _resource_identity(spec).items()):
                        raise FoundryBoundaryError(
                            "SL_FOUNDRY_RESOURCE_MISMATCH", "an input transaction changed during execution"
                        )
                job.verify_files()

            published = publish(
                result_frame, output, scratch_dir, check, None, job=job, verify_views=verify_views,
            )
    finally:
        cleanup_scratch()

    total_nanos = time.monotonic_ns() - job_start
    return FoundryTransformReport(
        schema_version=REPORT_SCHEMA_VERSION,
        shardloom_version=shardloom_version,
        transport=transport,
        route=route,
        execution_host=execution_host,
        query_engine="shardloom_native",
        resource_allocation=job.as_dict(),
        inputs=tuple(item.metadata_dict() for item in bound_inputs),
        output=published.as_dict(),
        timings_nanos={
            "io_and_conversion_nanos": io_nanos + build_nanos,
            "action_nanos": published.action_nanos,
            "engine_nanos": published.engine_nanos,
            "publication_nanos": published.publication_nanos,
            "total_job_nanos": total_nanos,
        },
        scratch_cleaned=not scratch_dir.exists(),
    )


# ---------------------------------------------------------------------------
# Stateful logical incremental & managed-Iceberg maintenance
# ---------------------------------------------------------------------------

_RETRACTABLE_OPERATORS = frozenset({"count", "sum"})


@dataclass(frozen=True, slots=True)
class IncrementalAggregateSpec:
    """Contract for exact maintained grouped COUNT(*) and exact integer SUM(col)."""

    source_rid: str
    group_by: tuple[str, ...]
    sum_columns: tuple[str, ...] = ()
    branch: str = "master"
    count_column: str = "row_count"
    sum_aliases: Mapping[str, str] | None = None
    delta_op_column: str | None = None
    retracted_operators: tuple[str, ...] = ()
    on_gap: str = "fail"
    operator_version: str = "exact_grouped_count_int_sum.v2"

    def __post_init__(self) -> None:
        if any(not isinstance(v, str) or not v.strip() for v in (self.source_rid, self.branch, self.operator_version)):
            raise FoundryBoundaryError(
                "SL_INCREMENTAL_INVALID_SPEC", "source_rid, branch and operator_version must be non-empty"
            )
        if isinstance(self.group_by, str) or isinstance(self.sum_columns, str):
            raise FoundryBoundaryError("SL_INCREMENTAL_INVALID_SPEC", "supply column sequences")
        object.__setattr__(self, "group_by", tuple(self.group_by))
        object.__setattr__(self, "sum_columns", tuple(self.sum_columns))
        if not self.group_by:
            raise FoundryBoundaryError(
                "SL_INCREMENTAL_INVALID_SPEC",
                "IncrementalAggregateSpec requires at least one group_by column",
            )
        for col in self.group_by:
            _validate_alias(col)
        for col in self.sum_columns:
            _validate_alias(col)
        _validate_alias(self.count_column)
        if self.delta_op_column is not None:
            _validate_alias(self.delta_op_column)
        if self.sum_aliases is not None:
            from types import MappingProxyType
            if set(self.sum_aliases).difference(self.sum_columns):
                raise FoundryBoundaryError("SL_INCREMENTAL_INVALID_SPEC", "unknown sum alias source")
            object.__setattr__(self, "sum_aliases", MappingProxyType(dict(self.sum_aliases)))
        outputs = (*self.group_by, self.count_column, *(self.output_sum_name(col) for col in self.sum_columns))
        keys = {_validate_alias(name) for name in outputs}
        if (len(keys) != len(outputs) or any(key.startswith("__sl_") for key in keys)
                or len(set(map(str.lower, self.sum_columns))) != len(self.sum_columns)):
            raise FoundryBoundaryError("SL_INCREMENTAL_INVALID_SPEC", "duplicate or reserved aggregate field")
        object.__setattr__(self, "retracted_operators", tuple(self.retracted_operators))
        for op in self.retracted_operators:
            if not isinstance(op, str) or op.strip().lower() not in _RETRACTABLE_OPERATORS:
                raise FoundryBoundaryError(
                    "SL_INCREMENTAL_UNSUPPORTED_OPERATOR",
                    f"incremental delta retraction is unsupported for operator {op!r}; "
                    "remove/retract requires full native recomputation",
                )
        if self.on_gap not in {"fail", "recompute"}:
            raise FoundryBoundaryError(
                "SL_INCREMENTAL_INVALID_SPEC",
                f"invalid on_gap={self.on_gap!r}; expected 'fail' or 'recompute'",
            )

    def output_sum_name(self, col: str) -> str:
        if self.sum_aliases and col in self.sum_aliases:
            return self.sum_aliases[col]
        return f"sum_{col}"


def execute_incremental_aggregate_transform(
    *,
    current_input: FoundryInputSpec,
    added_input: FoundryInputSpec | None = None,
    output: FoundryOutputSpec,
    spec: IncrementalAggregateSpec,
    checkpoint_store: IncrementalCheckpointStore | None,
    resources: FoundryResourceProfile,
    current_transaction_rid: str,
    previous_transaction_rid: str | None = None,
    is_snapshot_replacement: bool = False,
    transport: str = "native",
    route: str = FoundryRoute.SINGLE_NODE_NATIVE_TRANSFORM,
    execution_host: str = "local_foundry_adapter_fixture",
    binary: str | os.PathLike[str] | None = None,
    repo_root: str | os.PathLike[str] | None = None,
    check: bool = True,
) -> FoundryTransformReport:
    """Execute snapshot, append, or retraction incremental maintenance via ShardLoom."""

    if added_input is not None and checkpoint_store is None and output.write_mode == "replace":
        raise FoundryBoundaryError(
            "SL_INCREMENTAL_INVALID_MODE",
            "cannot replace a complete aggregate snapshot using only 'added' input without retained state; "
            "provide a checkpoint_store or use current_input complete recomputation",
        )
    if checkpoint_store is None:
        raise FoundryBoundaryError(
            "SL_INCREMENTAL_MISSING_CHECKPOINT_STORE",
            "stateful incremental maintenance requires an explicit IncrementalCheckpointStore",
        )

    if route not in FoundryRoute.ALL:
        raise FoundryBoundaryError("SL_FOUNDRY_INVALID_ROUTE", "unsupported Foundry execution route")
    if not isinstance(resources, FoundryResourceProfile):
        raise TypeError("resources must be a FoundryResourceProfile from map_foundry_resources()")

    from ._foundry_incremental import run

    return run(
        current=current_input, added=added_input, output=output, spec=spec, store=checkpoint_store,
        resources=resources, tx=current_transaction_rid, previous=previous_transaction_rid,
        replacement=is_snapshot_replacement, transport=transport, route=route, host=execution_host,
        binary=binary, repo_root=repo_root, check=check,
    )


__all__ = (
    "BoundFoundryInput",
    "FoundryAdapterError",
    "FoundryBoundaryError",
    "FoundryInputSpec",
    "FoundryOutputSpec",
    "FoundryPublishedOutput",
    "FoundryResourceProfile",
    "FoundryRoute",
    "FoundryTransformReport",
    "INCREMENTAL_STATE_SCHEMA_VERSION",
    "IncrementalAggregateSpec",
    "IncrementalCheckpointStore",
    "REPORT_SCHEMA_VERSION",
    "bind_foundry_input",
    "execute_foundry_transform",
    "execute_incremental_aggregate_transform",
    "map_foundry_resources",
    "publish_foundry_output",
    "redact_sensitive_text",
)
