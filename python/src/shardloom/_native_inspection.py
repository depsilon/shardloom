# SPDX-License-Identifier: Apache-2.0
"""Native schema, route and declaration inspection without executing the plan."""

from __future__ import annotations

from ._native_backend import _checked_native_call, _failure, native_resources
from ._result_schema import ResultType
from .execution_resources import ExecutionResources, local_resources
from .models import OutputEnvelope


class FrameSchema:
    __slots__ = ()

    def schema(
        self,
        *,
        check: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> tuple[tuple[str, ResultType], ...]:
        """Inspect typed native metadata without sampling rows or opening producers.

        Data-dependent schemas are available on the completed Result. Explicit
        sampled diagnostics remain available through describe_schema().
        """

        allocation = local_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        self.client._ensure_open()
        if getattr(self.client, "transport", "subprocess") != "native":
            raise ValueError("metadata schema inspection requires the in-process native transport")
        return self.client._native_backend_for().schema(self, allocation)


class NativeInspection:
    __slots__ = ()

    def explain(self, frame, *, check):
        """Inspect exactly the native binding used by this frame's actions."""
        from .errors import ShardLoomCommandError

        try:
            plan = self.declaration(frame, inspect_only=True)
            fields = _checked_native_call(plan.declaration_fields)
        except ShardLoomCommandError as error:
            # Binding normally runs inside an action. Preserve its diagnostic
            # and identify this call as inspection even when binding fails.
            report = OutputEnvelope.from_json({**error.envelope.raw, "command": "explain"})
            if check:
                raise ShardLoomCommandError(("shardloom._native", "explain"),
                    error.returncode, report, error.stderr) from error
            return report
        def describe_count(field, noun):
            count = fields[field]
            return f"{count} {noun}" if count == "1" else f"{count} {noun}s"

        sources = describe_count("source_count", "distinct source")
        relations = describe_count("bound_relation_count", "direct relation binding")
        repeated = describe_count("repeated_source_count", "source")
        summary = f"Native declaration with {sources} and {relations}"
        return OutputEnvelope.from_field_mapping(
            {**fields, "explain_scope": "native_declaration", "python_execution_transport": "native",
             "runtime_execution": False, "data_read": False, "write_io": False,
             "fallback_attempted": False, "external_engine_invoked": False},
            command="explain", summary=summary,
            human_text=(
                f"{summary}. The declaration references {repeated} more than once. "
                "No inputs were opened. Physical planning and resource admission "
                "are deferred to the action."
            ),
        )

    def schema(self, frame, allocation):
        from ._result_schema import schema_fields

        raw = _checked_native_call(self.declaration(frame).schema_json,
            resources=native_resources(self.module, allocation), timeout=self.timeout)
        return schema_fields(raw, "vortex.dtype.serde.v1")

    def route(self, request, allocation, *, check):
        """Inspect a bound action without turning live owners into CLI source paths."""
        from .client import PublicWorkflowRoute
        from .errors import ShardLoomCommandError

        try:
            resources = native_resources(self.module, allocation) if isinstance(allocation, ExecutionResources) else None
            fields = self._plan(request, allocation, resources=resources, inspect_only=True)
        except Exception as error:
            envelope = error.envelope if isinstance(error, ShardLoomCommandError) else _failure(error, check=False)
            report = OutputEnvelope.from_json({**envelope.raw, "command": "route"})
        else:
            blocked = fields["route_status"] == "blocked"
            summary = fields.get("action_diagnostic", "Bound native action. Physical planning and memory admission are pending.")
            report = OutputEnvelope.from_field_mapping(
                {**fields, "python_execution_transport": "native"}, command="route",
                status="unsupported" if blocked else "success", summary=summary, human_text=summary,
            )
        if report.is_error and check:
            raise ShardLoomCommandError(("shardloom._native", "route"), 2, report, "")
        return PublicWorkflowRoute(report)
