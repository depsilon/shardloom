"""Side-effect-free user context helpers for the ShardLoom Python client."""

from __future__ import annotations

import os
from datetime import date
from pathlib import Path
from typing import TYPE_CHECKING as _TYPE_CHECKING
from typing import Mapping, Sequence

from ._compat import dataclass
from . import client as _client
from . import _context_reports as _reports
from ._exports import DeferredMethod as _DeferredMethod, deferred_exports as _deferred_exports
from .client import (
    Binary,
    DEFAULT_PROFILE_ORDER,
    PublicWorkflowExecution,
    ShardLoomClient,
)
from .models import Diagnostic, OutputEnvelope
from .execution_resources import (
    ExecutionResourceLimits, ExecutionResources, _LocalRequest, local_declaration, local_resources, resolve_resources,
    merge_resource_limits,
)
from . import query as _query
from .query import (
    LazyFrame,
    Result,
    WorkflowSource,
)
from ._scope import LocalScope as _LocalScope
from . import diagnostics as _diagnostics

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


if _TYPE_CHECKING:
    from ._context_outputs import GeneratedOutputs as _GeneratedOutputs
    from ._context_services import ContextServices as _ContextServices
else:
    class _GeneratedOutputs:
        __slots__ = ()

        _DeferredMethod.install(locals(), "_context_outputs", "GeneratedOutputs", (
            "generated_output_to_object_store", "generated_output_to_partitioned_object_store",
            "foundry_generated_output",
        ))

    class _ContextServices:
        __slots__ = ()

        _DeferredMethod.install(locals(), "_context_services", "ContextServices", (
            "smoke_check", "capabilities",
            "adapters", "adapter_registry", "extension_registry", "extension_inspect",
            "udf_runtime_plan", "udf_registry", "udf_local_scalar_fixture_smoke",
            "embedding_vector_local_fixture_smoke", "functions", "operators", "sql_support",
            "dataframe_method_matrix", "front_door_parity_matrix",
            "front_door_semantic_surface_matrix", "user_route_capability_report",
            "user_surface_graduation_matrix", "local_vortex_primitive_route_report",
            "source_prepared_state_scope_report", "local_output_sink_scope_report",
            "dataframe_notebook_package_readiness", "etl_workflow_matrix",
            "compatibility_scoreboard", "wrapper_connector_registry", "deployment",
            "observability", "certification", "engines", "workflow_capabilities",
            "remote_api_capabilities", "cross_cg_capability_parity", "engine_selection",
            "engine_capability_matrix", "workload_certification_dossier", "claim_gate_closeout",
            "compute_capability_matrix", "semantic_conformance_suite",
            "rest_api_contract_plan", "serve_discovery_contract", "rest_api_plan_preview",
            "rest_api_local_lifecycle", "rest_api_event_stream", "rest_api_security_governance",
            "rest_api_data_plane", "live_change_contract_plan", "live_fixture_run",
            "hybrid_overlay_run", "live_hybrid_state_transition_smoke",
            "live_hybrid_durable_checkpoint_smoke", "distributed_local_fixture_run",
            "object_store_read_smoke", "object_store_partition_discovery_smoke",
            "object_store_write_smoke", "object_store_write_recovery_smoke",
            "local_table_metadata_read_smoke", "local_table_append_commit_rehearsal_smoke",
            "local_table_commit_recovery_smoke", "sqlite_local_import_export_smoke",
        ))


class ShardLoomContext(_LocalScope, _GeneratedOutputs, _ContextServices):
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
        self._resources = local_declaration(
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

    @property
    def resources(self) -> ExecutionResources | _LocalRequest | None:
        """Return configured values. Omitted fields stay unset until local execution."""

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
        self._clear_registries()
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
    ) -> _client.PublicWorkflowRoute:
        """Return the shared public route envelope before execution."""

        allocation = local_declaration(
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

        allocation = local_resources(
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

        allocation = local_resources(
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

    def sql_parse(
        self,
        statement: str,
        *,
        check: bool = False,
    ) -> _query.UnsupportedWorkflowOperationReport:
        """Return the unsupported report for SQL parsing."""

        return self._sql_unsupported("sql-parse", statement, check=check)

    def sql_bind(
        self,
        statement: str,
        *,
        check: bool = False,
    ) -> _query.UnsupportedWorkflowOperationReport:
        """Return the unsupported report for SQL binding."""

        return self._sql_unsupported("sql-bind", statement, check=check)

    def sql_plan(
        self,
        statement: str,
        *,
        check: bool = False,
    ) -> _query.UnsupportedWorkflowOperationReport:
        """Return the unsupported report for SQL planning."""

        return self._sql_unsupported("sql-plan", statement, check=check)

    def sql_execute(
        self,
        statement: str,
        *,
        check: bool = False,
    ) -> _query.UnsupportedWorkflowOperationReport:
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
        return self._sql_frame(
            statement, input=input, input_format=input_format,
            parameters=parameters, relations=relations,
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

        return _query.sequence(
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

        return _query.sql_values(
            values_clause,
            client=self.client,
            resources=self.resources, resource_limits=self.resource_limits,
        )

    def sql_literal_select(
        self,
        expression: object,
    ) -> LazyFrame:
        """Create a scoped SQL literal SELECT generated source for local output runtime."""

        return _query.sql_literal_select(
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
        allocation = local_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )

        _ = check
        return _query.dataframe_source_free_projection(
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
        allocation = local_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )

        _ = check
        return _query.dataframe_generated_with_column(
            name,
            expression,
            client=self.client,
            resources=allocation,
        )

    def read_vortex(
        self,
        uri: str | os.PathLike[str],
        *,
        schema: Mapping[str, object] | None = None,
    ) -> LazyFrame:
        """Declare a lazy native Vortex source using this context's client."""

        return self._read_file("vortex", uri, schema)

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

        resources = local_resources(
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

    def session(
        self, *, session_id: str | None = None,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        resource_limits: ExecutionResourceLimits | None = None,
        float_policy: str | None = None,
        recursion_limit: int | None = None,
    ) -> _diagnostics.ShardLoomSession:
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
        allocation = local_declaration(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=merge_resource_limits(self.resource_limits, resource_limits), origin="session",
        )
        from .session import ShardLoomSession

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
        allocation = local_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )
        return _query.from_result(result, client=self.client, engine_mode=self.engine,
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

        allocation = local_resources(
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
        allocation = local_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )

        return _query.from_rows(rows, schema=schema, client=self.client, resources=allocation)

    def from_batches(
        self, batches: object, *, schema: Mapping[str, object], streaming: bool = False,
    ) -> LazyFrame:
        """Declare resident or explicit streaming input without consuming it."""
        return _query.from_batches(batches, schema=schema, streaming=streaming, client=self.client, resources=self.resources, resource_limits=self.resource_limits)

    def literal_table(
        self, rows: Sequence[Mapping[str, object]], *, schema: Mapping[str, object] | None = None,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> LazyFrame:
        """Declare a literal table through this context's native engine."""
        allocation = local_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )

        return _query.literal_table(rows, schema=schema, client=self.client, resources=allocation)

    def range(
        self,
        start: int,
        end: int,
        *,
        step: int = 1,
        column: str = "value",
    ) -> LazyFrame:
        """Create a scoped ShardLoom-native range generator using this context's client."""

        return _query.range(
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
        allocation = local_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )

        return _query.calendar(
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
    ) -> LazyFrame | _query.UnsupportedWorkflowOperationReport:
        """Normalize a bounded pandas input into native scalar rows."""
        allocation = local_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )

        return _query.from_pandas(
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
    ) -> LazyFrame | _query.UnsupportedWorkflowOperationReport:
        """Import a columnar input directly when using the native transport.

        Native results from the same session retain their existing owner.
        The subprocess transport uses the explicit bounded row adapter.
        """
        allocation = local_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )

        return _query.from_arrow_table(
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
        allocation = local_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )
        return _query.from_vortex_ipc(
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
    ) -> LazyFrame | _query.UnsupportedWorkflowOperationReport:
        """Import a snapshot of an Arrow IPC file or stream under the current grant."""
        allocation = local_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )

        return _query.from_arrow_ipc(
            source,
            schema=schema,
            client=self.client,
            engine_mode=self.engine,
            check=check,
            resources=allocation,
        )

    def _capability_view(self, scope: str, *, check: bool) -> _reports.CapabilityView:
        normalized = _reports._normalize_scope_name(scope)
        return _reports.CapabilityView(
            scope=normalized,
            envelope=self.client.capabilities(normalized, check=check),
        )

    def _sql_unsupported(
        self,
        operation: str,
        statement: str,
        *,
        check: bool,
    ) -> _query.UnsupportedWorkflowOperationReport:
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
        return _query.UnsupportedWorkflowOperationReport(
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
    ) -> _query.UnsupportedWorkflowOperationReport:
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
        return _query.UnsupportedWorkflowOperationReport(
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

    resources = local_declaration(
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
) -> _diagnostics.ShardLoomSession:
    """Return a caller-owned local ShardLoom session.

    This is a convenience wrapper over `context(...).session(...)`; constructing
    it does not run the CLI or create a daemon/global cache.
    """

    resources = local_declaration(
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


def _normalize_engine_mode(engine: str) -> str:
    normalized = engine.strip().lower().replace("_", "-")
    if normalized not in SUPPORTED_ENGINE_MODES:
        raise ValueError(f"engine must be one of {SUPPORTED_ENGINE_MODES}; got {engine!r}")
    return normalized


# Keep existing module imports available without loading reports on every request.
if _TYPE_CHECKING:
    from .query import (
        read as read_source, read_arrow_ipc as read_arrow_ipc, read_avro as read_avro,
        read_csv as read_csv, read_json as read_json, read_orc as read_orc,
        read_parquet as read_parquet, read_tsv as read_tsv, read_vortex as read_vortex,
    )
    from .query import UnsupportedWorkflowOperationReport as UnsupportedWorkflowOperationReport, sql as sql_workflow
    from .query import sql_literal_select as generated_sql_literal_select, sql_values as generated_sql_values
    import json as json
    from time import time_ns as time_ns
    from hashlib import sha256 as sha256
    from .session import ShardLoomSession as ShardLoomSession
    from ._context_reports import (
        CapabilityPosture as CapabilityPosture, CapabilityView as CapabilityView,
        ContextCapabilities as ContextCapabilities,
        DataFrameFutureContractClassification as DataFrameFutureContractClassification,
        DataFrameFutureContractClassificationMatrix as DataFrameFutureContractClassificationMatrix,
        DataFrameMethodCapability as DataFrameMethodCapability,
        DataFrameMethodCapabilityMatrix as DataFrameMethodCapabilityMatrix,
        DataFrameNotebookPackageReadinessReport as DataFrameNotebookPackageReadinessReport,
        DataFrameNotebookPackageReadinessRow as DataFrameNotebookPackageReadinessRow,
        DatabaseWarehouseBoundaryMatrix as DatabaseWarehouseBoundaryMatrix,
        DatabaseWarehouseBoundaryMatrixRow as DatabaseWarehouseBoundaryMatrixRow,
        ETLWorkflowCapabilityMatrix as ETLWorkflowCapabilityMatrix,
        ETLWorkflowCapabilityRow as ETLWorkflowCapabilityRow,
        FoundryGeneratedOutputReport as FoundryGeneratedOutputReport,
        FrontDoorParityMatrix as FrontDoorParityMatrix, FrontDoorParityRow as FrontDoorParityRow,
        FrontDoorSemanticSurfaceMatrix as FrontDoorSemanticSurfaceMatrix,
        FrontDoorSemanticSurfaceRow as FrontDoorSemanticSurfaceRow,
        GeneratedObjectStoreOutputReport as GeneratedObjectStoreOutputReport,
        GeneratedPartitionedObjectStoreOutputReport as GeneratedPartitionedObjectStoreOutputReport,
        GeneratedSourceApiAdmissionMatrix as GeneratedSourceApiAdmissionMatrix,
        GeneratedSourceApiAdmissionRow as GeneratedSourceApiAdmissionRow,
        GeneratedSourceCaseCapability as GeneratedSourceCaseCapability,
        GeneratedSourceCertificateContract as GeneratedSourceCertificateContract,
        GeneratedSourceEvidenceAlignmentReport as GeneratedSourceEvidenceAlignmentReport,
        GeneratedSourceEvidenceAlignmentRow as GeneratedSourceEvidenceAlignmentRow,
        LocalOutputSinkScopeReport as LocalOutputSinkScopeReport,
        LocalVortexPrimitiveRouteReport as LocalVortexPrimitiveRouteReport,
        LocalVortexPrimitiveRouteRow as LocalVortexPrimitiveRouteRow,
        ObjectStoreAdmissionLadder as ObjectStoreAdmissionLadder,
        ObjectStoreAdmissionLadderRow as ObjectStoreAdmissionLadderRow,
        OpenLineageFacetMappingReport as OpenLineageFacetMappingReport,
        OpenLineageFacetMappingRow as OpenLineageFacetMappingRow,
        OpenTelemetryTraceExportContractReport as OpenTelemetryTraceExportContractReport,
        OpenTelemetryTraceExportSpanRow as OpenTelemetryTraceExportSpanRow,
        PUBLIC_ROUTE_REUSE_MATRIX_REQUIRED_ROW_IDS as PUBLIC_ROUTE_REUSE_MATRIX_REQUIRED_ROW_IDS,
        PUBLIC_ROUTE_REUSE_MATRIX_SCHEMA_VERSION as PUBLIC_ROUTE_REUSE_MATRIX_SCHEMA_VERSION,
        PUBLIC_ROUTE_REUSE_MATRIX_SPINE as PUBLIC_ROUTE_REUSE_MATRIX_SPINE,
        PublicFrontDoorRouteRow as PublicFrontDoorRouteRow,
        PublicRouteReuseMatrixRow as PublicRouteReuseMatrixRow,
        SourceFreeGeneratedOutputCompatibilityContract as SourceFreeGeneratedOutputCompatibilityContract,
        SourceFreeGeneratedOutputCompatibilityRow as SourceFreeGeneratedOutputCompatibilityRow,
        SourcePreparedStateScopeReport as SourcePreparedStateScopeReport,
        TableFormatBoundaryMatrix as TableFormatBoundaryMatrix,
        TableFormatBoundaryMatrixRow as TableFormatBoundaryMatrixRow,
        UniversalCompatibilityRow as UniversalCompatibilityRow,
        UniversalCompatibilityScoreboard as UniversalCompatibilityScoreboard,
        UserRouteCapabilityReport as UserRouteCapabilityReport,
        UserRouteCapabilityRow as UserRouteCapabilityRow,
        UserSurfaceGraduationMatrix as UserSurfaceGraduationMatrix,
        UserSurfaceGraduationRow as UserSurfaceGraduationRow,
        V1_FRONT_DOOR_EXAMPLE_SCENARIO_IDS as V1_FRONT_DOOR_EXAMPLE_SCENARIO_IDS,
        V1_FRONT_DOOR_EXPECTED_ERROR_SCENARIO_IDS as V1_FRONT_DOOR_EXPECTED_ERROR_SCENARIO_IDS,
        V1_FRONT_DOOR_PENDING_PARITY_ROW_IDS as V1_FRONT_DOOR_PENDING_PARITY_ROW_IDS,
        V1_FRONT_DOOR_SCOPE_DOCUMENT as V1_FRONT_DOOR_SCOPE_DOCUMENT,
        V1_FRONT_DOOR_SUPPORTED_PARITY_ROW_IDS as V1_FRONT_DOOR_SUPPORTED_PARITY_ROW_IDS,
        V1_LOCAL_OUTPUT_SINK_DEFAULT_OUTPUT_FORMATS as V1_LOCAL_OUTPUT_SINK_DEFAULT_OUTPUT_FORMATS,
        V1_LOCAL_OUTPUT_SINK_FEATURE_GATED_OUTPUT_FORMATS as V1_LOCAL_OUTPUT_SINK_FEATURE_GATED_OUTPUT_FORMATS,
        V1_LOCAL_OUTPUT_SINK_GOLDEN_FIXTURE_PATHS as V1_LOCAL_OUTPUT_SINK_GOLDEN_FIXTURE_PATHS,
        V1_LOCAL_OUTPUT_SINK_REQUIRED_RUNTIME_FIELDS as V1_LOCAL_OUTPUT_SINK_REQUIRED_RUNTIME_FIELDS,
        V1_LOCAL_OUTPUT_SINK_ROUTE_IDS as V1_LOCAL_OUTPUT_SINK_ROUTE_IDS,
        V1_LOCAL_OUTPUT_SINK_SCOPE_DOCUMENT as V1_LOCAL_OUTPUT_SINK_SCOPE_DOCUMENT,
        V1_LOCAL_OUTPUT_SINK_SUPPORTED_OUTPUT_FORMATS as V1_LOCAL_OUTPUT_SINK_SUPPORTED_OUTPUT_FORMATS,
        V1_LOCAL_OUTPUT_SINK_UNSUPPORTED_BOUNDARY_IDS as V1_LOCAL_OUTPUT_SINK_UNSUPPORTED_BOUNDARY_IDS,
        V1_LOCAL_OUTPUT_SINK_USER_WRITE_METHODS as V1_LOCAL_OUTPUT_SINK_USER_WRITE_METHODS,
        V1_LOCAL_OUTPUT_SINK_WRITE_POLICY_IDS as V1_LOCAL_OUTPUT_SINK_WRITE_POLICY_IDS,
        V1_SOURCE_PREPARED_CANONICAL_ROUTE as V1_SOURCE_PREPARED_CANONICAL_ROUTE,
        V1_SOURCE_PREPARED_GOLDEN_FIXTURE_PATHS as V1_SOURCE_PREPARED_GOLDEN_FIXTURE_PATHS,
        V1_SOURCE_PREPARED_INVALIDATION_CASE_IDS as V1_SOURCE_PREPARED_INVALIDATION_CASE_IDS,
        V1_SOURCE_PREPARED_REQUIRED_RUNTIME_FIELDS as V1_SOURCE_PREPARED_REQUIRED_RUNTIME_FIELDS,
        V1_SOURCE_PREPARED_ROUTE_IDS as V1_SOURCE_PREPARED_ROUTE_IDS,
        V1_SOURCE_PREPARED_STATE_SCOPE_DOCUMENT as V1_SOURCE_PREPARED_STATE_SCOPE_DOCUMENT,
        V1_SOURCE_PREPARED_SUPPORTED_INPUT_FORMATS as V1_SOURCE_PREPARED_SUPPORTED_INPUT_FORMATS,
        V1_SOURCE_PREPARED_UNSUPPORTED_BOUNDARY_IDS as V1_SOURCE_PREPARED_UNSUPPORTED_BOUNDARY_IDS,
        V1_VORTEX_FEATURE_PROFILE_DECISION as V1_VORTEX_FEATURE_PROFILE_DECISION,
        V1_VORTEX_RUNTIME_SCOPE_DOCUMENT as V1_VORTEX_RUNTIME_SCOPE_DOCUMENT,
        V1_VORTEX_SUPPORTED_BENCHMARK_SCENARIO_IDS as V1_VORTEX_SUPPORTED_BENCHMARK_SCENARIO_IDS,
        V1_VORTEX_SUPPORTED_PRIMITIVE_ROUTE_IDS as V1_VORTEX_SUPPORTED_PRIMITIVE_ROUTE_IDS,
        V1_VORTEX_SUPPORTED_STARTING_STATES as V1_VORTEX_SUPPORTED_STARTING_STATES,
        V1_VORTEX_UNSUPPORTED_BOUNDARY_IDS as V1_VORTEX_UNSUPPORTED_BOUNDARY_IDS,
        WrapperConnectorRegistry as WrapperConnectorRegistry,
        WrapperConnectorRegistryRow as WrapperConnectorRegistryRow,
    )
    from .query import (
        from_batches as from_batches, from_rows as from_rows,
        literal_table as generated_literal_table,
        dataframe_source_free_projection as generated_dataframe_source_free_projection,
        dataframe_generated_with_column as generated_dataframe_generated_with_column,
        range as generated_range, sequence as generated_sequence, calendar as generated_calendar,
        from_pandas as from_pandas, from_vortex_ipc as from_vortex_ipc, from_result as from_result,
        from_arrow_table as from_arrow_table, from_arrow_ipc as from_arrow_ipc,
    )
    from .client import (
        PublicWorkflowRoute as PublicWorkflowRoute,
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
        "UnsupportedWorkflowOperationReport": "query",
        "read_source": ("query", "read"),
        **dict.fromkeys((
            "read_arrow_ipc", "read_avro", "read_csv", "read_json", "read_orc", "read_parquet", "read_tsv", "read_vortex",
        ), "query"),
        "sql_workflow": ("query", "sql"),
        **dict.fromkeys((
            "_OBJECT_STORE_GENERATED_OUTPUT_DEFAULT_ROWS",
            "_require_non_empty_text",
            "_object_store_generated_output_requires_report_only",
            "_normalize_generated_object_store_output_format",
            "_generated_object_store_staging_path",
            "_normalize_generated_output_partition_segments",
            "_require_safe_partition_path_part",
            "_generated_partition_output_file_name",
            "_foundry_generated_output_requires_report_only",
            "_default_foundry_evidence_dataset_path",
            "_write_foundry_style_dataset_metadata",
            "_write_foundry_style_dataset",
            "_write_text_workspace_safe",
            "_ensure_workspace_safe_directory",
            "_reject_workspace_unsafe_path",
        ), "_context_outputs"),
        "generated_sql_literal_select": ("query", "sql_literal_select"),
        "generated_sql_values": ("query", "sql_values"),
        **_reports._REPORTS,
        "ShardLoomSession": "session",
        "from_batches": "query",
        "from_rows": "query",
        "generated_literal_table": ("query", "literal_table"),
        "generated_dataframe_source_free_projection": ("query", "dataframe_source_free_projection"),
        "generated_dataframe_generated_with_column": ("query", "dataframe_generated_with_column"),
        "generated_range": ("query", "range"),
        "generated_sequence": ("query", "sequence"),
        "generated_calendar": ("query", "calendar"),
        "from_pandas": "query",
        "from_vortex_ipc": "query",
        "from_result": "query",
        "from_arrow_table": "query",
        "from_arrow_ipc": "query",
        "ClaimGateCloseoutReport": "client",
        "ComputeCapabilityMatrix": "client",
        "EngineCapabilityMatrix": "client",
        "EngineSelectionPlan": "client",
        "PublicWorkflowRoute": "client",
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
    modules={"json": "json", "time_ns": ("time", "time_ns"), "sha256": ("hashlib", "sha256")},
)
