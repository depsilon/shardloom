# SPDX-License-Identifier: Apache-2.0
"""Output, conversion and preparation methods for an existing lazy frame."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Mapping, Sequence

from . import client as _client
from . import query as _query
from .client import CommandPart
from .execution_resources import ExecutionResources, local_resources
from .query import (
    LazyFrame, Result, UnsupportedWorkflowOperationReport, _frame_action,
    _is_declared_local_source, _prepare_vortex_schema_hints, _terminal_resource_kwargs,
    _validate_positive_row_count,
)


def _prepared_vortex_target_path(
    source_uri: str,
    *,
    target_vortex_path: str | os.PathLike[str] | None,
    workspace: str | os.PathLike[str] | None,
) -> str | os.PathLike[str]:
    if target_vortex_path is not None and workspace is not None:
        raise ValueError(
            "prepare_vortex accepts either target_vortex_path or workspace, not both"
        )
    if target_vortex_path is not None:
        return target_vortex_path
    if workspace is None:
        raise ValueError(
            "prepare_vortex requires target_vortex_path or workspace=... so the "
            "caller-owned VortexPreparedState artifact location is explicit"
        )
    source_name = Path(source_uri).name or "source"
    stem = Path(source_name).stem or "source"
    return Path(workspace).expanduser() / f"{stem}.vortex"


def _generated_prepared_vortex_target_path(
    stem: str,
    *,
    target_vortex_path: str | os.PathLike[str] | None,
    workspace: str | os.PathLike[str] | None,
) -> str | os.PathLike[str]:
    if target_vortex_path is not None and workspace is not None:
        raise ValueError(
            "generated prepare_vortex accepts either target_vortex_path or workspace, not both"
        )
    if target_vortex_path is not None:
        return target_vortex_path
    if workspace is None:
        raise ValueError(
            "generated prepare_vortex requires target_vortex_path or workspace=... so the "
            "caller-owned VortexPreparedState artifact location is explicit"
        )
    return Path(workspace).expanduser() / f"{_safe_generated_vortex_stem(stem)}.vortex"


def _safe_generated_vortex_stem(stem: str) -> str:
    normalized = "".join(
        char.lower() if char.isalnum() else "-" for char in str(stem).strip()
    ).strip("-")
    while "--" in normalized:
        normalized = normalized.replace("--", "-")
    return normalized or "generated-source"


class FrameOutputs:
    """Output, conversion and preparation methods for an existing lazy frame."""

    def write(
        self,
        target_uri: str | os.PathLike[str],
        *,
        output_format: str = "jsonl",
        allow_overwrite: bool = False,
        reuse: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = True,
    ) -> (
        Result | UnsupportedWorkflowOperationReport
    ):
        """Write this complete native declaration through the requested output adapter."""
        from ._write_options import _public_write_request_for_format

        requested_output = _public_write_request_for_format(output_format)
        return self._public_workflow_write_report(
            target_uri, requested_output=requested_output, allow_overwrite=allow_overwrite, reuse=reuse,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources, max_parallelism=max_parallelism, spill=spill, check=check,
        )

    def write_jsonl(
        self,
        target_uri: str | os.PathLike[str],
        *,
        allow_overwrite: bool = False,
        reuse: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = True,
    ) -> Result | UnsupportedWorkflowOperationReport:
        """Alias for `write(..., output_format="jsonl")`."""

        return self.write(
            target_uri,
            output_format="jsonl",
            allow_overwrite=allow_overwrite,
            reuse=reuse,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism,
            spill=spill,
            check=check,
        )

    def write_json(
        self,
        target_uri: str | os.PathLike[str],
        *,
        allow_overwrite: bool = False,
        reuse: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = True,
    ) -> Result | UnsupportedWorkflowOperationReport:
        """Alias for `write(..., output_format="json")` (one JSON array)."""

        return self.write(
            target_uri,
            output_format="json",
            allow_overwrite=allow_overwrite,
            reuse=reuse,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism,
            spill=spill,
            check=check,
        )

    def write_csv(
        self,
        target_uri: str | os.PathLike[str],
        *,
        allow_overwrite: bool = False,
        reuse: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = True,
    ) -> Result | UnsupportedWorkflowOperationReport:
        """Alias for `write(..., output_format="csv")`."""

        return self.write(
            target_uri,
            output_format="csv",
            allow_overwrite=allow_overwrite,
            reuse=reuse,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism,
            spill=spill,
            check=check,
        )

    def write_parquet(
        self,
        target_uri: str | os.PathLike[str],
        *,
        allow_overwrite: bool = False,
        reuse: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = True,
    ) -> Result | UnsupportedWorkflowOperationReport:
        """Alias for `write(..., output_format="parquet")`.

        The CLI must be built with `--features universal-format-io`; default
        binaries return ShardLoom's deterministic Parquet sink blocker.
        """

        return self.write(
            target_uri,
            output_format="parquet",
            allow_overwrite=allow_overwrite,
            reuse=reuse,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism,
            spill=spill,
            check=check,
        )

    def write_arrow_ipc(
        self,
        target_uri: str | os.PathLike[str],
        *,
        allow_overwrite: bool = False,
        reuse: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = True,
    ) -> Result | UnsupportedWorkflowOperationReport:
        """Alias for `write(..., output_format="arrow-ipc")`.

        The CLI must be built with `--features universal-format-io`; default
        binaries return ShardLoom's deterministic Arrow IPC sink blocker.
        """

        return self.write(
            target_uri,
            output_format="arrow-ipc",
            allow_overwrite=allow_overwrite,
            reuse=reuse,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism,
            spill=spill,
            check=check,
        )

    def write_avro(
        self,
        target_uri: str | os.PathLike[str],
        *,
        allow_overwrite: bool = False,
        reuse: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = True,
    ) -> Result | UnsupportedWorkflowOperationReport:
        """Alias for `write(..., output_format="avro")`.

        The CLI must be built with `--features universal-format-io`; default
        binaries return ShardLoom's deterministic Avro sink blocker.
        """

        return self.write(
            target_uri,
            output_format="avro",
            allow_overwrite=allow_overwrite,
            reuse=reuse,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism,
            spill=spill,
            check=check,
        )

    def write_orc(
        self,
        target_uri: str | os.PathLike[str],
        *,
        allow_overwrite: bool = False,
        reuse: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = True,
    ) -> Result | UnsupportedWorkflowOperationReport:
        """Alias for `write(..., output_format="orc")`.

        The CLI must be built with `--features universal-format-io`; default
        binaries return ShardLoom's deterministic ORC sink blocker.
        """

        return self.write(
            target_uri,
            output_format="orc",
            allow_overwrite=allow_overwrite,
            reuse=reuse,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism,
            spill=spill,
            check=check,
        )

    def fanout(
        self,
        outputs: Mapping[str, CommandPart] | Sequence[tuple[str, CommandPart]],
        *,
        allow_overwrite: bool = False,
        reuse: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = True,
    ) -> (
        Result | UnsupportedWorkflowOperationReport
    ):
        """Write one declared workflow through the common multi-output owner."""
        from ._write_options import _normalize_fanout_outputs, _public_write_request_for_format

        normalized_outputs = _normalize_fanout_outputs(outputs)
        output_format, output_path = normalized_outputs[0]
        return self._public_workflow_write_report(
            output_path, requested_output=_public_write_request_for_format(output_format),
            allow_overwrite=allow_overwrite, fanout_outputs=normalized_outputs[1:],
            reuse=reuse,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources, max_parallelism=max_parallelism, spill=spill, check=check,
        )

    def to_pandas(
        self,
        *,
        limit: int | None = None,
        check: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> object | UnsupportedWorkflowOperationReport:
        """Return a pandas DataFrame at an explicit bounded materialization boundary."""

        allocation = local_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        pandas = _query._optional_module("pandas")
        if pandas is None:
            return self._unsupported_operation(
                "to-pandas",
                "missing optional dependency: pandas",
                check=check,
            )
        report = self._bounded_materialization_report(limit=limit, check=check, resources=allocation)
        if isinstance(report, UnsupportedWorkflowOperationReport):
            return report
        from ._result_exports import _result_to_pandas
        return _result_to_pandas(report, pandas)

    def to_arrow(
        self,
        *,
        limit: int | None = None,
        check: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> object | UnsupportedWorkflowOperationReport:
        """Return a PyArrow table at an explicit bounded materialization boundary."""

        allocation = local_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        pyarrow = _query._optional_module("pyarrow")
        if pyarrow is None:
            return self._unsupported_operation(
                "to-arrow",
                "missing optional dependency: pyarrow",
                check=check,
            )
        report = self._bounded_materialization_report(limit=limit, check=check, resources=allocation)
        if isinstance(report, UnsupportedWorkflowOperationReport):
            return report
        from ._result_exports import _result_to_arrow_table
        return _result_to_arrow_table(report, pyarrow)

    def to_arrow_table(
        self,
        *,
        limit: int | None = None,
        check: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> object | UnsupportedWorkflowOperationReport:
        """Return a PyArrow table for admitted bounded local-source workflows."""

        allocation = local_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        pyarrow = _query._optional_module("pyarrow")
        if pyarrow is None:
            return self._unsupported_operation(
                "to-arrow-table",
                "missing optional dependency: pyarrow",
                check=check,
            )
        report = self._bounded_materialization_report(limit=limit, check=check, resources=allocation)
        if isinstance(report, UnsupportedWorkflowOperationReport):
            return report
        from ._result_exports import _result_to_arrow_table
        return _result_to_arrow_table(report, pyarrow)

    def to_arrow_ipc(
        self,
        *,
        limit: int | None = None,
        check: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> bytes | UnsupportedWorkflowOperationReport:
        """Return Arrow IPC stream bytes for admitted bounded local-source workflows."""

        allocation = local_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        pyarrow = _query._optional_module("pyarrow")
        if pyarrow is None:
            return self._unsupported_operation(
                "to-arrow-ipc",
                "missing optional dependency: pyarrow",
                check=check,
            )
        report = self._bounded_materialization_report(limit=limit, check=check, resources=allocation)
        if isinstance(report, UnsupportedWorkflowOperationReport):
            return report
        from ._result_exports import _result_to_arrow_ipc
        return _result_to_arrow_ipc(report, pyarrow)

    def to_numpy(
        self,
        *,
        limit: int | None = None,
        check: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> object | UnsupportedWorkflowOperationReport:
        """Return a NumPy array for admitted bounded local-source workflow rows."""

        allocation = local_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        numpy = _query._optional_module("numpy")
        if numpy is None:
            return self._unsupported_operation(
                "to-numpy",
                "missing optional dependency: numpy",
                check=check,
            )
        report = self._bounded_materialization_report(limit=limit, check=check, resources=allocation)
        if isinstance(report, UnsupportedWorkflowOperationReport):
            return report
        from ._result_exports import _result_to_numpy
        return _result_to_numpy(report, numpy)

    def to_python_objects(
        self,
        *,
        check: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> tuple[Mapping[str, Any], ...] | UnsupportedWorkflowOperationReport:
        """Return bounded Python row objects for admitted local-source workflows."""

        allocation = local_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        report = self._bounded_materialization_report(limit=None, check=check, resources=allocation)
        if isinstance(report, UnsupportedWorkflowOperationReport):
            return report
        return report.python_objects

    def prepare_vortex(
        self,
        target_vortex_path: str | os.PathLike[str] | None = None,
        *,
        workspace: str | os.PathLike[str] | None = None,
        input_format: str | None = None,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        allow_overwrite: bool = False,
        certification_level: str = "ingest_certified",
        check: bool = True,
    ) -> _client.VortexIngestSmokeReport | Result | UnsupportedWorkflowOperationReport:
        """Prepare this raw local source into a caller-owned `VortexPreparedState`.

        When `workspace` is supplied without `target_vortex_path`, the target is derived as
        `<workspace>/<source-stem>.vortex`. The real CLI `vortex-prepare` route writes the selected
        single `.vortex` artifact and reports no-sidecar evidence; callers opt into replacing an
        existing artifact with ``allow_overwrite=True`` when the writer admits replacement.
        """

        resources = local_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )
        if self.engine_mode not in {"auto", "batch"}:
            raise ValueError(
                "LazyFrame.prepare_vortex currently supports engine_mode='auto' or 'batch' "
                "for scoped local batch preparation; live/hybrid preparation remains gated"
            )
        if self.source.memory_input:
            target = _generated_prepared_vortex_target_path(
                self.source.uri.rsplit("/", 1)[-1],
                target_vortex_path=target_vortex_path, workspace=workspace,
            )
            return self.write_vortex(
                target, allow_overwrite=allow_overwrite, check=check,
                resources=resources,
            )
        if self.source.source_format == "vortex":
            raise ValueError(
                "LazyFrame.prepare_vortex starts from raw compatibility input; "
                "read_vortex(...) sources are already Vortex-native"
            )
        if not _is_declared_local_source(self.source):
            raise ValueError(
                "LazyFrame.prepare_vortex requires a local CSV, JSON/JSONL/NDJSON, Parquet, "
                "Arrow IPC, Avro, or ORC source"
            )
        if self.operations:
            raise ValueError(
                "LazyFrame.prepare_vortex prepares the raw local source before query operators; "
                "call it directly on read_*(...) or use write_vortex(...) for a query-result sink"
            )
        target = _prepared_vortex_target_path(
            self.source.uri,
            target_vortex_path=target_vortex_path,
            workspace=workspace,
        )
        return self.client.vortex_prepare(
            self.source.uri,
            target,
            input_format=input_format,
            schema=_prepare_vortex_schema_hints(self.source),
            allow_overwrite=allow_overwrite,
            certification_level=certification_level,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism,
            check=check,
        )

    def write_vortex(
        self,
        target_uri: str | os.PathLike[str],
        *,
        allow_overwrite: bool = False,
        reuse: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = True,
    ) -> Result | UnsupportedWorkflowOperationReport:
        """Write native Vortex output through the common output adapter contract."""
        return self.write(target_uri, output_format="vortex", allow_overwrite=allow_overwrite, reuse=reuse,
                          memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources, max_parallelism=max_parallelism, spill=spill, check=check)


    def _public_workflow_write_report(
        self,
        target_uri: str | os.PathLike[str],
        *,
        requested_output: str,
        allow_overwrite: bool,
        check: bool,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        fanout_outputs: Sequence[tuple[str, CommandPart]] | None = None,
        reuse: bool = True,
    ) -> Result | UnsupportedWorkflowOperationReport:
        inputs = self._action_inputs()
        if inputs is None:
            operation = "fanout" if fanout_outputs is not None else requested_output
            return self._unsupported_operation(operation, str(target_uri), check=check)
        if "sql_statement" in inputs:
            inputs["source_schema"] = _prepare_vortex_schema_hints(self.source)

        def execute():
            execution = self.client.public_workflow_run(
                self._surface,
                **inputs,
                requested_output=requested_output,
                output_ref=target_uri,
                fanout_outputs=fanout_outputs,
                materialization_policy="bounded",
                evidence_level="production_admitted_local_workflow",
                bounded=True,
                allow_overwrite=allow_overwrite,
                **_terminal_resource_kwargs(memory_gb, max_parallelism, spill, inherited=self.resources, limits=self.resource_limits, memory_bytes=memory_bytes, resources=resources),
                check=check,
            )
            return Result(
                workflow=self, operation=requested_output, envelope=execution.envelope,
            )
        return _frame_action(self, "fanout" if fanout_outputs is not None else "write", execute, reuse=reuse)

    def _bounded_materialization_report(
        self,
        *,
        limit: int | None,
        check: bool,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> Result | UnsupportedWorkflowOperationReport:
        allocation = local_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        if limit is not None:
            _validate_positive_row_count("materialization limit", limit)
        report = self.collect(limit=limit, check=check, resources=allocation)
        if isinstance(report, UnsupportedWorkflowOperationReport):
            return report
        if report.status != "success":
            return UnsupportedWorkflowOperationReport(report.workflow, "collect", report.envelope)
        return report
