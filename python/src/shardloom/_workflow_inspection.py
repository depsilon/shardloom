# SPDX-License-Identifier: Apache-2.0
"""Bounded schema, quality, profile and display requests on a lazy frame."""

from __future__ import annotations

import os
from typing import Mapping

from . import _workflow_quality
from . import query as q
from ._query_reports import (
    WorkflowDataQualityReport,
    WorkflowNotebookPreview,
    WorkflowProfileReport,
    WorkflowQuarantineReport,
    WorkflowSchemaReport,
    WorkflowSchemaValidationReport,
    _WorkflowDataQualityCheckSpec,
)
from ._workflow_io import _normalize_optional_quarantine_output_format
from .execution_resources import ExecutionResources, resolve_resources


def profile(
    source_frame: q.LazyFrame, /,
    limit: int = 100,
    *,
    check: bool = True,
    memory_gb: int | None = None,
    memory_bytes: int | None = None,
    max_parallelism: int | None = None,
    resources: ExecutionResources | None = None,
) -> (
    WorkflowProfileReport
    | q.Result
    | q.UnsupportedWorkflowOperationReport
):
    allocation = resolve_resources(
        memory_gb=memory_gb, memory_bytes=memory_bytes,
        max_parallelism=max_parallelism, resources=resources,
        inherited=source_frame.resources, limits=source_frame.resource_limits,
    )
    q._validate_positive_row_count("profile limit", limit)
    report = source_frame._bounded_materialization_report(limit=limit, check=check, resources=allocation)
    if isinstance(report, q.UnsupportedWorkflowOperationReport):
        return report
    return WorkflowProfileReport(
        workflow=source_frame,
        smoke_report=report,
        schema_report=_workflow_quality.inspect_sample(source_frame, report).schema,
        limit=limit,
    )


def describe_schema(
    source_frame: q.LazyFrame, /,
    *,
    check: bool = False,
    memory_gb: int | None = None,
    memory_bytes: int | None = None,
    max_parallelism: int | None = None,
    resources: ExecutionResources | None = None,
) -> WorkflowSchemaReport | q.UnsupportedWorkflowOperationReport:
    allocation = resolve_resources(
        memory_gb=memory_gb, memory_bytes=memory_bytes,
        max_parallelism=max_parallelism, resources=resources,
        inherited=source_frame.resources, limits=source_frame.resource_limits,
    )
    return _bounded_schema_report(source_frame, check=check, resources=allocation)


def validate_schema(
    source_frame: q.LazyFrame, /,
    schema: Mapping[str, object],
    *,
    check: bool = False,
    memory_gb: int | None = None,
    memory_bytes: int | None = None,
    max_parallelism: int | None = None,
    resources: ExecutionResources | None = None,
) -> WorkflowSchemaValidationReport | q.UnsupportedWorkflowOperationReport:
    allocation = resolve_resources(
        memory_gb=memory_gb, memory_bytes=memory_bytes,
        max_parallelism=max_parallelism, resources=resources,
        inherited=source_frame.resources, limits=source_frame.resource_limits,
    )
    normalized = q._normalize_schema(schema)
    if not normalized:
        raise ValueError("schema validation contract must not be empty")
    report = _bounded_schema_report(source_frame, check=check, resources=allocation)
    if isinstance(report, q.UnsupportedWorkflowOperationReport):
        return report
    return _workflow_quality._validate_workflow_schema(report, normalized)


def data_quality_check(
    source_frame: q.LazyFrame, /,
    *checks: object,
    check: bool = False,
    memory_gb: int | None = None,
    memory_bytes: int | None = None,
    max_parallelism: int | None = None,
    resources: ExecutionResources | None = None,
) -> WorkflowDataQualityReport | q.UnsupportedWorkflowOperationReport:
    allocation = resolve_resources(
        memory_gb=memory_gb, memory_bytes=memory_bytes,
        max_parallelism=max_parallelism, resources=resources,
        inherited=source_frame.resources, limits=source_frame.resource_limits,
    )
    normalized_checks = q._normalize_columns(checks)
    parsed_checks = _workflow_quality._parse_data_quality_checks(normalized_checks)
    if parsed_checks is not None:
        result = source_frame._bounded_materialization_report(limit=100, check=check, resources=allocation)
        if isinstance(result, q.UnsupportedWorkflowOperationReport):
            return result
        quality, _ = _workflow_quality.classify(_workflow_quality.inspect_sample(source_frame, result), parsed_checks)
        return quality
    return source_frame._unsupported_operation(
        "data-quality",
        ",".join(normalized_checks),
        check=check,
    )


def data_quality_summary(
    source_frame: q.LazyFrame, /,
    *,
    check: bool = False,
    memory_gb: int | None = None,
    memory_bytes: int | None = None,
    max_parallelism: int | None = None,
    resources: ExecutionResources | None = None,
) -> WorkflowDataQualityReport | q.UnsupportedWorkflowOperationReport:
    allocation = resolve_resources(
        memory_gb=memory_gb, memory_bytes=memory_bytes,
        max_parallelism=max_parallelism, resources=resources,
        inherited=source_frame.resources, limits=source_frame.resource_limits,
    )
    report = _bounded_schema_report(source_frame, check=check, resources=allocation)
    if isinstance(report, q.UnsupportedWorkflowOperationReport):
        return report
    return WorkflowDataQualityReport(schema_report=report)


def quarantine(
    source_frame: q.LazyFrame, /,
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
) -> WorkflowQuarantineReport | q.UnsupportedWorkflowOperationReport:
    allocation = resolve_resources(
        memory_gb=memory_gb, memory_bytes=memory_bytes,
        max_parallelism=max_parallelism, resources=resources,
        inherited=source_frame.resources, limits=source_frame.resource_limits,
    )
    q._validate_positive_row_count("quarantine limit", limit)
    parsed_checks: tuple[_WorkflowDataQualityCheckSpec, ...] | None = None
    if checks:
        normalized_checks = q._normalize_columns(checks)
        parsed_checks = _workflow_quality._parse_data_quality_checks(normalized_checks)
        if parsed_checks is None:
            return source_frame._unsupported_operation(
                "quarantine",
                ",".join(normalized_checks),
                check=check,
            )
    report = source_frame._bounded_materialization_report(limit=limit, check=check, resources=allocation)
    if isinstance(report, q.UnsupportedWorkflowOperationReport):
        return report
    sample = _workflow_quality.inspect_sample(source_frame, report)
    parsed_checks = parsed_checks or _workflow_quality.default_checks(sample)
    quality_report, flags = _workflow_quality.classify(sample, parsed_checks, quarantine=True)
    rows = tuple(row for row, failed in zip(sample.rows, flags) if failed)
    normalized_output_format = _normalize_optional_quarantine_output_format(
        target_uri, output_format,
    )
    sink_report: q.Result | None = None
    if target_uri is not None and rows and normalized_output_format is not None:
        schema = sample.schema.schema_map
        # Keep unique and invalid-column checks report-only. A supported
        # write consumes the same bounded result that was classified.
        if all(
            spec.kind in {"not_null", "regex"} and spec.column in schema
            and (spec.kind != "regex" or schema[spec.column] == "utf8")
            and q._is_sql_identifier(spec.column)
            for spec in parsed_checks
        ):
            from ._memory_sources import _selected_sample_frame
            selected = _selected_sample_frame(source_frame, report, flags, rows, allocation)
            sink = selected.write(
                target_uri, output_format=normalized_output_format,
                allow_overwrite=allow_overwrite, check=check, resources=allocation,
            )
            if isinstance(sink, q.UnsupportedWorkflowOperationReport):
                return sink
            sink_report = sink
    return WorkflowQuarantineReport(
        workflow=source_frame,
        quality_report=quality_report,
        checks=tuple(spec.raw for spec in parsed_checks),
        rows=rows,
        limit=limit,
        target_uri=None if target_uri is None else str(target_uri),
        output_format=normalized_output_format,
        sink_report=sink_report,
    )


def display(
    source_frame: q.LazyFrame, /,
    limit: int = 20,
    *,
    check: bool = False,
    memory_gb: int | None = None,
    memory_bytes: int | None = None,
    max_parallelism: int | None = None,
    resources: ExecutionResources | None = None,
) -> WorkflowNotebookPreview | q.UnsupportedWorkflowOperationReport:
    allocation = resolve_resources(
        memory_gb=memory_gb, memory_bytes=memory_bytes,
        max_parallelism=max_parallelism, resources=resources,
        inherited=source_frame.resources, limits=source_frame.resource_limits,
    )
    q._validate_positive_row_count("display limit", limit)
    report = source_frame._bounded_materialization_report(limit=limit, check=check, resources=allocation)
    if isinstance(report, q.UnsupportedWorkflowOperationReport):
        return report
    return WorkflowNotebookPreview(
        workflow=source_frame,
        smoke_report=report,
        limit=limit,
    )


def _bounded_schema_report(
    source_frame: q.LazyFrame, /, *, check: bool,
    memory_gb: int | None = None,
    memory_bytes: int | None = None,
    max_parallelism: int | None = None,
    resources: ExecutionResources | None = None,
) -> WorkflowSchemaReport | q.UnsupportedWorkflowOperationReport:
    allocation = resolve_resources(
        memory_gb=memory_gb, memory_bytes=memory_bytes,
        max_parallelism=max_parallelism, resources=resources,
        inherited=source_frame.resources, limits=source_frame.resource_limits,
    )
    report = source_frame._bounded_materialization_report(limit=100, check=check, resources=allocation)
    if isinstance(report, q.UnsupportedWorkflowOperationReport):
        return report
    return _workflow_quality.inspect_sample(source_frame, report).schema
