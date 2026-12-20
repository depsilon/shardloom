# SPDX-License-Identifier: Apache-2.0
"""Planning, reporting and preview methods for an existing lazy frame."""

from __future__ import annotations

import os
from typing import Mapping

from ._compat import dataclass
from . import _workflow_reports as _reports
from . import client as _client
from .client import PublicWorkflowExecution, PublicWorkflowRoute
from .execution_resources import ExecutionResources, local_resources
from .models import Diagnostic, OutputEnvelope
from .query import (
    LazyFrame, Result, UnsupportedWorkflowOperationReport, WorkflowSource, _is_declared_local_source,
    _prepare_vortex_schema_hints, _public_workflow_input_format, _source_format_for_local_source_ref,
    _sql_filter_looks_like_substring_contains, _sql_text_looks_like_cast,
    _terminal_resource_kwargs, _validate_positive_row_count, _workflow_has_top_n_shape,
)


@dataclass(frozen=True, slots=True)
class WorkflowCertificationReport:
    """Report-only certificate surfaces for a lazy workflow."""

    workflow: "LazyFrame"
    execution_certificate_plan: OutputEnvelope
    native_io_envelope_plan: OutputEnvelope
    certification_capabilities: OutputEnvelope

    @property
    def envelopes(self) -> tuple[OutputEnvelope, ...]:
        """Return all certificate-related envelopes."""

        return (
            self.execution_certificate_plan,
            self.native_io_envelope_plan,
            self.certification_capabilities,
        )

    @property
    def fallback_attempted(self) -> bool:
        """Whether any certificate surface attempted fallback execution."""

        return any(envelope.fallback.attempted for envelope in self.envelopes)

    @property
    def diagnostics(self) -> tuple[Diagnostic, ...]:
        """Return certificate and capability diagnostics."""

        return tuple(
            diagnostic
            for envelope in self.envelopes
            for diagnostic in envelope.diagnostics
        )


@dataclass(frozen=True, slots=True)
class UnsupportedWorkflowReport:
    """Aggregated diagnostics for report-only lazy workflow inspection."""

    workflow: "LazyFrame"
    input_plan: OutputEnvelope
    explain: OutputEnvelope
    estimate: OutputEnvelope
    certification: WorkflowCertificationReport

    @property
    def envelopes(self) -> tuple[OutputEnvelope, ...]:
        """Return all envelopes collected for the report."""

        return (
            self.input_plan,
            self.explain,
            self.estimate,
            *self.certification.envelopes,
        )

    @property
    def diagnostics(self) -> tuple[Diagnostic, ...]:
        """Return all diagnostics across the collected envelopes."""

        return tuple(
            diagnostic
            for envelope in self.envelopes
            for diagnostic in envelope.diagnostics
        )

    @property
    def fallback_attempted(self) -> bool:
        """Whether any inspected surface attempted fallback execution."""

        return any(envelope.fallback.attempted for envelope in self.envelopes)

    @property
    def unsupported_reasons(self) -> tuple[str, ...]:
        """Return stable unsupported diagnostic reasons/messages."""

        reasons: list[str] = []
        for diagnostic in self.diagnostics:
            if diagnostic.reason:
                reasons.append(diagnostic.reason)
            elif diagnostic.message:
                reasons.append(diagnostic.message)
        return tuple(dict.fromkeys(reasons))

    @property
    def materialization_boundaries(self) -> tuple[str, ...]:
        """Return materialization-related fields from collected envelopes."""

        boundaries: list[str] = []
        for envelope in self.envelopes:
            for key, value in envelope.field_map.items():
                if "materialization" in key and value not in {"", "false", "none"}:
                    boundaries.append(f"{envelope.command}:{key}={value}")
        return tuple(dict.fromkeys(boundaries))


class FrameInspection:
    """Planning, reporting and preview methods for an existing lazy frame."""

    def plan(self, *, check: bool = False) -> OutputEnvelope:
        """Return a side-effect-free input/read planning envelope."""

        if self.source.source_format == "vortex":
            return self.client.vortex_read_plan(self.source.uri, check=check)
        return self.client.input_plan(
            self.source.uri,
            source_format=self.source.source_format,
            check=check,
        )

    def explain(self, *, check: bool = False) -> OutputEnvelope:
        """Inspect native relation bindings without reading inputs or preparing a query.

        A successful declaration report describes logical inputs only. Physical
        planning and resource admission remain part of the requested action.
        The subprocess transport retains the CLI operation-summary contract.
        """

        if self.client.transport == "native":
            return self.client._native_backend_for().explain(self, check=check)
        return self.client.explain(self.operation_summary, check=check)

    def estimate(self, *, check: bool = False) -> OutputEnvelope:
        """Return the CLI estimate envelope for this logical workflow summary."""

        return self.client.estimate(self.operation_summary, check=check)

    def route(
        self,
        *,
        requested_output: str = "collect",
        output_ref: str | os.PathLike[str] | None = None,
        execution_policy: str | None = None,
        materialization_policy: str = "bounded",
        evidence_level: str = "runtime_smoke",
        bounded: bool | None = None,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = False,
    ) -> PublicWorkflowRoute:
        """Return the shared public route envelope for this lazy workflow."""

        effective_execution_policy, normalized_bounded = self._action_policy(
            requested_output, execution_policy, bounded)
        effective_evidence_level = evidence_level
        if (
            evidence_level == "runtime_smoke"
            and _is_declared_local_source(self.source)
        ):
            effective_evidence_level = "production_admitted_local_workflow"
        resource_options = _terminal_resource_kwargs(
            memory_gb, max_parallelism, spill, inherited=self.resources, limits=self.resource_limits,
            memory_bytes=memory_bytes, resources=resources, required=False,
        )
        if getattr(self.client, "transport", "subprocess") == "native":
            allocation = resource_options["resources"]
            return self.client._native_backend_for(allocation).route(
                dict(_native_frame=self, surface=self._surface, requested_output=requested_output,
                     output_ref=output_ref, execution_policy=effective_execution_policy,
                     materialization_policy=materialization_policy, evidence_level=effective_evidence_level,
                     bounded=normalized_bounded, spill=spill),
                allocation, check=check,
            )
        relational_statement = self._relation_statement()
        return self.client.public_workflow_route(
            self._surface,
            **self._declared_input_kwargs(),
            sql_statement=relational_statement,
            plan_summary=self.operation_summary,
            requested_output=requested_output,
            output_ref=output_ref,
            execution_policy=effective_execution_policy,
            materialization_policy=materialization_policy,
            evidence_level=effective_evidence_level,
            bounded=normalized_bounded,
            check=check,
            **resource_options,
        )

    def run(
        self,
        *,
        requested_output: str = "collect",
        output_ref: str | os.PathLike[str] | None = None,
        execution_policy: str | None = None,
        materialization_policy: str = "bounded",
        evidence_level: str = "runtime_smoke",
        bounded: bool | None = None,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = True,
    ) -> PublicWorkflowExecution:
        """Execute this lazy workflow with the ShardLoom engine."""

        effective_execution_policy, normalized_bounded = self._action_policy(
            requested_output, execution_policy, bounded)
        inputs = self._action_inputs(allow_summary=True)
        assert inputs is not None
        return self.client.public_workflow_run(
            self._surface,
            **inputs,
            requested_output=requested_output,
            output_ref=output_ref,
            execution_policy=effective_execution_policy,
            materialization_policy=materialization_policy,
            evidence_level=evidence_level,
            bounded=normalized_bounded,
            **_terminal_resource_kwargs(memory_gb, max_parallelism, spill, inherited=self.resources, limits=self.resource_limits, memory_bytes=memory_bytes, resources=resources),
            check=check,
        )

    def prepare(
        self,
        target_vortex_path: str | os.PathLike[str],
        *,
        evidence_level: str = "production_admitted_local_workflow",
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> PublicWorkflowExecution:
        """Load or reuse this source in a Vortex file without executing the query."""

        source = self.source
        if source.relation is not None:
            relation = source.relation
            if relation.input_uri is not None:
                source = next((item for item in relation.source_bindings
                               if item.uri == relation.input_uri),
                              WorkflowSource(relation.input_format or
                                  _source_format_for_local_source_ref(relation.input_uri) or "auto",
                                  relation.input_uri))
            elif len(relation.source_bindings) == 1 and not relation.relations:
                source = relation.source_bindings[0]
            else:
                raise ValueError("prepare() requires one explicit file source; use write_vortex() to execute a composed query")
        return self.client.public_workflow_prepare(
            self._surface,
            input_uri=source.uri,
            input_format=_public_workflow_input_format(source),
            source_schema=_prepare_vortex_schema_hints(source),
            output_ref=target_vortex_path,
            plan_summary=self.operation_summary,
            evidence_level=evidence_level,
            **_terminal_resource_kwargs(memory_gb, max_parallelism,
                memory_bytes=memory_bytes, resources=resources,
                inherited=self.resources, limits=self.resource_limits),
            check=check,
        )

    def profile(
        self,
        limit: int = 100,
        *,
        check: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> (
        _reports.WorkflowProfileReport
        | Result
        | UnsupportedWorkflowOperationReport
    ):
        """Execute one bounded sample and inspect its values/schema in Python.

        This is a data-consuming diagnostic, not a metadata-only explain call.
        """
        from . import _workflow_inspection
        return _workflow_inspection.profile(
            self, limit, check=check, memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
        )

    def schema_contract(
        self,
        schema: Mapping[str, object],
        *,
        check: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> _reports.WorkflowSchemaValidationReport | UnsupportedWorkflowOperationReport:
        """Alias for exact bounded schema validation over admitted local-source workflows."""

        allocation = local_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        return self.validate_schema(schema, check=check, resources=allocation)

    def describe_schema(
        self,
        *,
        check: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> _reports.WorkflowSchemaReport | UnsupportedWorkflowOperationReport:
        """Return detailed bounded schema evidence for admitted local-source workflows."""
        from . import _workflow_inspection
        return _workflow_inspection.describe_schema(
            self, check=check, memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
        )

    def validate_schema(
        self,
        schema: Mapping[str, object],
        *,
        check: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> _reports.WorkflowSchemaValidationReport | UnsupportedWorkflowOperationReport:
        """Validate an expected schema against admitted local-source rows."""
        from . import _workflow_inspection
        return _workflow_inspection.validate_schema(
            self, schema, check=check, memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
        )

    def data_quality_check(
        self,
        *checks: object,
        check: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> _reports.WorkflowDataQualityReport | UnsupportedWorkflowOperationReport:
        """Run bounded data-quality checks for admitted local-source workflows."""
        from . import _workflow_inspection
        return _workflow_inspection.data_quality_check(
            self, *checks, check=check, memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
        )

    def data_quality(
        self,
        *checks: object,
        check: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> _reports.WorkflowDataQualityReport | UnsupportedWorkflowOperationReport:
        """Alias for bounded data-quality checks."""

        allocation = local_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        return self.data_quality_check(*checks, check=check, resources=allocation)

    def data_quality_summary(
        self,
        *,
        check: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> _reports.WorkflowDataQualityReport | UnsupportedWorkflowOperationReport:
        """Return bounded null-count and schema summary for admitted workflows."""
        from . import _workflow_inspection
        return _workflow_inspection.data_quality_summary(
            self, check=check, memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
        )

    def quarantine(
        self,
        target_uri: str | os.PathLike[str] | None = None,
        *checks: object,
        output_format: str | None = None,
        limit: int = 100,
        allow_overwrite: bool = False,
        check: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> _reports.WorkflowQuarantineReport | UnsupportedWorkflowOperationReport:
        """Return bounded quarantine evidence for admitted local-source workflows."""
        from . import _workflow_inspection
        return _workflow_inspection.quarantine(
            self, target_uri, *checks, output_format=output_format, limit=limit,
            allow_overwrite=allow_overwrite, check=check, memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
        )

    def preview(
        self,
        limit: int = 20,
        *,
        check: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> Result | UnsupportedWorkflowOperationReport:
        """Return a bounded local preview when admitted, otherwise report unsupported."""

        allocation = local_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        _validate_positive_row_count("preview limit", limit)
        return self.limit(limit).collect(check=check, resources=allocation)

    def head(
        self,
        limit: int = 20,
        *,
        check: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> Result | UnsupportedWorkflowOperationReport:
        """Return a bounded preview report using familiar DataFrame naming."""

        allocation = local_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        _validate_positive_row_count("head limit", limit)
        return self.limit(limit).collect(check=check, resources=allocation)

    def take(
        self,
        count: int,
        *,
        check: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> Result | UnsupportedWorkflowOperationReport:
        """Return a bounded preview report for the requested row count."""

        allocation = local_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        _validate_positive_row_count("take limit", count)
        return self.limit(count).collect(check=check, resources=allocation)

    def display(
        self,
        limit: int = 20,
        *,
        check: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> _reports.WorkflowNotebookPreview | UnsupportedWorkflowOperationReport:
        """Return a bounded notebook/display preview for admitted workflows."""
        from . import _workflow_inspection
        return _workflow_inspection.display(
            self, limit, check=check, memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
        )

    def certify(self, *, check: bool = False) -> WorkflowCertificationReport:
        """Return validation reports for this workflow without executing it."""

        return WorkflowCertificationReport(
            workflow=self,
            execution_certificate_plan=self.client.execution_certificate_plan(check=check),
            native_io_envelope_plan=self.client.native_io_envelope_plan(check=check),
            certification_capabilities=self.client.capabilities("certification", check=check),
        )

    def engine_selection(
        self,
        *,
        boundedness: str = "snapshot",
        update_mode: str = "snapshot",
        output_mode: str = "snapshot",
        check: bool = False,
    ) -> _client.EngineSelectionPlan:
        """Return engine selection/rejection for this lazy workflow."""

        return self.client.engine_selection_plan(
            self.engine_mode,
            boundedness=boundedness,
            update_mode=update_mode,
            output_mode=output_mode,
            check=check,
        )

    def unsupported_report(self, *, check: bool = False) -> UnsupportedWorkflowReport:
        """Collect unsupported diagnostics and no-fallback evidence for the workflow."""

        return UnsupportedWorkflowReport(
            workflow=self,
            input_plan=self.plan(check=check),
            explain=self.explain(check=check),
            estimate=self.estimate(check=check),
            certification=self.certify(check=check),
        )

    def _native_vortex_blocker_operation(self, operation: str, target_ref: str | None) -> str:
        if self.source.source_format != "vortex":
            return operation
        normalized = operation.replace("_", "-")
        if normalized.startswith("native-vortex-"):
            return normalized
        if normalized in {
            "write-vortex",
            "write-parquet",
            "write-arrow-ipc",
            "write-arrow",
            "write-ipc",
            "write-avro",
            "write-orc",
            "write-jsonl",
            "write-csv",
            "fanout",
        }:
            return "native-vortex-sink"
        if normalized in {"join", "merge"} or any(
            op.kind == "join" for op in self.operations
        ):
            return "native-vortex-join"
        if normalized in {"aggregate", "aggregation", "agg", "group-by", "groupby"} or any(
            op.kind in {"aggregate", "group_by"} for op in self.operations
        ):
            return "native-vortex-aggregate"
        if normalized in {"nlargest", "nsmallest"} or _workflow_has_top_n_shape(
            self.operations
        ):
            return "native-vortex-top-n"
        if normalized in {"astype", "cast", "try-cast"} or any(
            op.kind == "with_column"
            and any(_sql_text_looks_like_cast(value) for value in op.values)
            for op in self.operations
        ):
            return "native-vortex-cast"
        if target_ref is not None and _sql_text_looks_like_cast(target_ref):
            return "native-vortex-cast"
        if any(
            op.kind == "filter" and _sql_filter_looks_like_substring_contains(op.values[0])
            for op in self.operations
        ):
            return "native-vortex-string-contains"
        return operation
