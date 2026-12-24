# SPDX-License-Identifier: Apache-2.0
"""Context discovery, service contracts and explicitly requested fixture operations."""

from __future__ import annotations

import os
from typing import Sequence

from . import client as _client
from . import _context_reports as _reports
from .context import DEFAULT_CAPABILITY_SCOPES
from .execution_resources import ExecutionResources, resolve_resources
from .models import OutputEnvelope


class ContextServices:
    __slots__ = ()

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
