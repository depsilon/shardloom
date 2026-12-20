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
from . import _context_reports as _reports
from ._exports import deferred_exports as _deferred_exports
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
    UnsupportedWorkflowOperationReport,
    Result,
    WorkflowSource,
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
_OBJECT_STORE_GENERATED_OUTPUT_DEFAULT_ROWS: tuple[Mapping[str, object], ...] = (
    {"value": 1},
)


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
        from ._connected import Catalog
        self.catalog = Catalog(self.client)
        from ._batch_function import BatchFunctionRegistry
        self.batch_functions = BatchFunctionRegistry(self.client)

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
    ) -> _reports.ContextCapabilities:
        """Collect side-effect-free capability envelopes for common workflow scopes."""

        selected_scopes = (
            tuple(DEFAULT_CAPABILITY_SCOPES) if scopes is None else tuple(scopes)
        )
        views = {
            _reports._normalize_scope_name(scope): self._capability_view(scope, check=check)
            for scope in selected_scopes
        }
        input_adapters = (
            self.client.input_adapters(check=check) if include_input_adapters else None
        )
        return _reports.ContextCapabilities(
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

    def adapters(self, *, check: bool = True) -> _reports.CapabilityView:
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

    def functions(self, *, check: bool = True) -> _reports.CapabilityView:
        """Return function capability discovery."""

        return self._capability_view("functions", check=check)

    def operators(self, *, check: bool = True) -> _reports.CapabilityView:
        """Return operator capability discovery."""

        return self._capability_view("operators", check=check)

    def sql_support(self, *, check: bool = True) -> _reports.CapabilityView:
        """Return SQL capability discovery."""

        return self._capability_view("sql", check=check)

    def dataframe_method_matrix(
        self,
        *,
        check: bool = True,
    ) -> _reports.DataFrameMethodCapabilityMatrix:
        """Return the report-only DataFrame/query-builder method capability matrix."""

        return self._capability_view("dataframe", check=check).dataframe_method_matrix

    def front_door_parity_matrix(
        self,
        *,
        check: bool | None = None,
    ) -> _reports.FrontDoorParityMatrix:
        """Return SQL/Python/DataFrame front-door parity and broad-gap posture."""

        from ._workflow_catalog import FRONT_DOOR_PARITY_ROWS

        _ = check
        return _reports.FrontDoorParityMatrix(rows=FRONT_DOOR_PARITY_ROWS)

    def front_door_semantic_surface_matrix(
        self,
        *,
        check: bool | None = None,
    ) -> _reports.FrontDoorSemanticSurfaceMatrix:
        """Return scoped SQL and DataFrame-style semantic claim boundaries."""

        from ._workflow_catalog import FRONT_DOOR_SEMANTIC_SURFACE_ROWS

        _ = check
        return _reports.FrontDoorSemanticSurfaceMatrix(rows=FRONT_DOOR_SEMANTIC_SURFACE_ROWS)

    def user_route_capability_report(
        self,
        *,
        check: bool | None = None,
    ) -> _reports.UserRouteCapabilityReport:
        """Return user/agent route choices with Vortex normalization boundaries."""

        from ._workflow_catalog import USER_ROUTE_CAPABILITY_ROWS

        _ = check
        return _reports.UserRouteCapabilityReport(rows=USER_ROUTE_CAPABILITY_ROWS)

    def user_surface_graduation_matrix(
        self,
        *,
        check: bool | None = None,
    ) -> _reports.UserSurfaceGraduationMatrix:
        """Return the 6C user-surface graduation posture matrix."""

        from ._workflow_catalog import USER_SURFACE_GRADUATION_ROWS

        _ = check
        return _reports.UserSurfaceGraduationMatrix(rows=USER_SURFACE_GRADUATION_ROWS)

    def local_vortex_primitive_route_report(
        self,
        *,
        check: bool | None = None,
    ) -> _reports.LocalVortexPrimitiveRouteReport:
        """Return operation-level local Vortex primitive route coverage."""

        from ._workflow_catalog import LOCAL_VORTEX_PRIMITIVE_ROUTE_ROWS

        _ = check
        return _reports.LocalVortexPrimitiveRouteReport(rows=LOCAL_VORTEX_PRIMITIVE_ROUTE_ROWS)


    def source_prepared_state_scope_report(
        self,
        *,
        check: bool | None = None,
    ) -> _reports.SourcePreparedStateScopeReport:
        """Return v1 SourceState and prepared-state reuse scope posture."""

        _ = check
        return _reports.SourcePreparedStateScopeReport(
            user_routes=self.user_route_capability_report(),
        )

    def local_output_sink_scope_report(
        self,
        *,
        check: bool | None = None,
    ) -> _reports.LocalOutputSinkScopeReport:
        """Return v1 local output and sink scope posture."""

        from ._dataframe_catalog import DATAFRAME_METHOD_CAPABILITY_ROWS

        _ = check
        return _reports.LocalOutputSinkScopeReport(
            dataframe_methods=DATAFRAME_METHOD_CAPABILITY_ROWS,
            user_routes=self.user_route_capability_report(),
        )

    def dataframe_notebook_package_readiness(
        self,
        *,
        check: bool = True,
    ) -> _reports.DataFrameNotebookPackageReadinessReport:
        """Return DataFrame/notebook/package readiness and publication posture."""

        return self._capability_view(
            "dataframe",
            check=check,
        ).dataframe_notebook_package_readiness

    def etl_workflow_matrix(
        self,
        *,
        check: bool = True,
    ) -> _reports.ETLWorkflowCapabilityMatrix:
        """Return the report-only ETL workflow capability matrix."""

        return self._capability_view("workflow", check=check).etl_workflow_matrix

    def compatibility_scoreboard(
        self,
        *,
        check: bool = True,
    ) -> _reports.UniversalCompatibilityScoreboard:
        """Return the universal source/sink compatibility coverage scoreboard."""

        return self._capability_view(
            "compatibility",
            check=check,
        ).universal_compatibility_scoreboard

    def wrapper_connector_registry(
        self,
        *,
        check: bool = True,
    ) -> _reports.WrapperConnectorRegistry:
        """Return the wrapper/connector implementation registry."""

        return self._capability_view(
            "api-surfaces",
            check=check,
        ).wrapper_connector_registry

    def deployment(self, *, check: bool = True) -> _reports.CapabilityView:
        """Return deployment/package capability discovery."""

        return self._capability_view("deployment", check=check)

    def observability(self, *, check: bool = True) -> _reports.CapabilityView:
        """Return observability/lineage capability discovery."""

        return self._capability_view("observability", check=check)

    def certification(self, *, check: bool = True) -> _reports.CapabilityView:
        """Return certification capability discovery."""

        return self._capability_view("certification", check=check)

    def engines(self, *, check: bool = True) -> _reports.CapabilityView:
        """Return CG-22 engine-mode capability discovery."""

        return self._capability_view("engines", check=check)

    def workflow_capabilities(self, *, check: bool = True) -> _reports.CapabilityView:
        """Return CG-21 workflow capability parity discovery."""

        return self._capability_view("workflow", check=check)

    def remote_api_capabilities(self, *, check: bool = True) -> _reports.CapabilityView:
        """Return CG-23 remote/API capability parity discovery."""

        return self._capability_view("remote-api", check=check)

    def cross_cg_capability_parity(self, *, check: bool = True) -> _reports.CapabilityView:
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
    ) -> _reports.GeneratedObjectStoreOutputReport | UnsupportedWorkflowOperationReport:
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
        generated_report = _query.from_rows(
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
        return _reports.GeneratedObjectStoreOutputReport(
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
    ) -> _reports.GeneratedPartitionedObjectStoreOutputReport | UnsupportedWorkflowOperationReport:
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
        return _reports.GeneratedPartitionedObjectStoreOutputReport(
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
    ) -> _reports.FoundryGeneratedOutputReport | UnsupportedWorkflowOperationReport:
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
        generated_report = _query.from_rows(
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
        return _reports.FoundryGeneratedOutputReport(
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
        allocation = local_declaration(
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
    ) -> LazyFrame | UnsupportedWorkflowOperationReport:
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
    ) -> LazyFrame | UnsupportedWorkflowOperationReport:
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
    ) -> LazyFrame | UnsupportedWorkflowOperationReport:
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
) -> ShardLoomSession:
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


def _normalize_engine_mode(engine: str) -> str:
    normalized = engine.strip().lower().replace("_", "-")
    if normalized not in SUPPORTED_ENGINE_MODES:
        raise ValueError(f"engine must be one of {SUPPORTED_ENGINE_MODES}; got {engine!r}")
    return normalized


# Keep existing module imports available without loading reports on every request.
if _TYPE_CHECKING:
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
        **_reports._REPORTS,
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
)
