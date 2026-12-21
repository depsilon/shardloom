# SPDX-License-Identifier: Apache-2.0
"""Client commands that ordinary plan declarations never need."""

from __future__ import annotations

import os
from typing import Mapping, Sequence

from . import _client_reports as _reports
from ._client_defaults import (
    DEFAULT_COMPATIBILITY_SOURCE_SMOKE_INPUTS,
    DEFAULT_VORTEX_COMMIT_INTENT_SIGNALS,
    DEFAULT_VORTEX_COMMIT_MARKER_SIGNALS,
    DEFAULT_VORTEX_COMMIT_PROTOCOL_SIGNALS,
    DEFAULT_VORTEX_LOCAL_COMMIT_RECOVERY_SIGNALS,
    DEFAULT_VORTEX_OUTPUT_PAYLOAD_SIGNALS,
    DEFAULT_VORTEX_STAGED_MANIFEST_SIGNALS,
    DEFAULT_VORTEX_WRITE_INTENT_SIGNALS,
    DEFAULT_WORKFLOW_READINESS_COMPATIBILITY_TARGET_URI,
    DEFAULT_WORKFLOW_READINESS_REMOTE_SOURCES,
    DEFAULT_WORKFLOW_READINESS_TARGET_URI,
    DEFAULT_WORKFLOW_READINESS_WORKSPACE,
)
from ._version import __version__
from .client import (
    CommandPart,
    FanoutOutputs,
    PublicWorkflowExecution,
    _BoundCommand,
    _schema_command_arg,
)
from ._workflow_arguments import _columns_arg, _positive_int
from .execution_resources import ExecutionResources, local_resources, resolve_resources, resource_command_args
from .models import OutputEnvelope


class ClientCommands:
    """Optional command methods bound directly to the requesting client."""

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
    ) -> _reports.PublicWorkflowRoute:
        """Return the side-effect-free public route envelope for a declared workflow."""

        options = dict(locals())
        del options["self"], options["check"]
        args = self._public_workflow_facade_args("route", **options)
        return _reports.PublicWorkflowRoute(self.run(args, check=check))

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

        resources = local_resources(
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
        return _reports.VortexIngestSmokeReport(self.run(_BoundCommand(self, command), check=check))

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
            allocation = local_resources(
                memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
                max_parallelism=max_parallelism, inherited=self.resources, limits=self.resource_limits,
            )
            return self.run(
                _BoundCommand(self, ["vortex-run", str(dataset_uri), primitive, *resource_command_args(allocation)]),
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
        allocation = local_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism, inherited=self.resources, limits=self.resource_limits,
        )
        if execute_local_encoded_count:
            args.append("--execute-local-encoded-count")
        args.extend(resource_command_args(allocation))
        return self.run(_BoundCommand(self, args), check=check)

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
        _require_inspection_only(memory_gb, memory_bytes, max_parallelism, resources)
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
        _require_inspection_only(memory_gb, memory_bytes, max_parallelism, resources)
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
        _require_inspection_only(memory_gb, memory_bytes, max_parallelism, resources)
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
        _require_inspection_only(memory_gb, memory_bytes, max_parallelism, resources)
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

        resources = local_resources(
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

        import platform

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


def _require_inspection_only(memory_gb, memory_bytes, max_parallelism, resources) -> None:
    if any(value is not None for value in (memory_gb, memory_bytes, max_parallelism, resources)):
        raise ValueError("execution resource options require explicit local execution")
