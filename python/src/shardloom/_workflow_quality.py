"""Classify one explicit bounded sample, keeping result positions for delivery."""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any, Mapping, NamedTuple

from ._query_reports import (
    WorkflowDataQualityCheckResult, WorkflowDataQualityReport, WorkflowSchemaField,
    WorkflowSchemaMismatch, WorkflowSchemaReport, WorkflowSchemaValidationReport,
    _WorkflowDataQualityCheckSpec,
)
from ._temporal import parse_temporal_declaration

if TYPE_CHECKING:
    from .query import LazyFrame, Result


class Sample(NamedTuple):
    schema: WorkflowSchemaReport
    rows: tuple[Mapping[str, Any], ...]


def inspect_sample(workflow: LazyFrame, result: Result) -> Sample:
    rows = result.result_rows
    declared = dict(workflow.source.schema)
    fields = []
    for name, dtype in result.result_schema:
        nulls = sum(row[name] is None for row in rows)
        fields.append(WorkflowSchemaField(
            name=name, dtype=dtype.label, nullable=dtype.nullable,
            declared_dtype=declared.get(name),
            observed_non_null_count=len(rows) - nulls, null_count=nulls,
        ))
    return Sample(WorkflowSchemaReport(workflow, result, tuple(fields)), rows)


def _normalize_schema_dtype_token(value: str | None) -> str | None:
    if value is None:
        return None
    if temporal := parse_temporal_declaration(value):
        return temporal
    normalized = value.strip().lower().replace("-", "_")
    aliases = {
        "boolean": "bool",
        "bool": "bool",
        "int": "int64",
        "integer": "int64",
        "i64": "int64",
        "int64": "int64",
        "long": "int64",
        "float": "float64",
        "double": "float64",
        "f64": "float64",
        "float64": "float64",
        "str": "utf8",
        "string": "utf8",
        "utf8": "utf8",
        "date": "date32",
        "date32": "date32",
        "timestamp": "timestamp_micros",
        "timestamp_micros": "timestamp_micros",
    }
    return aliases.get(normalized, normalized)


def _validate_workflow_schema(
    report: WorkflowSchemaReport,
    expected_schema: tuple[tuple[str, str], ...],
) -> WorkflowSchemaValidationReport:
    observed = report.schema_map
    expected = {
        name: _normalize_schema_dtype_token(dtype) or dtype
        for name, dtype in expected_schema
    }
    missing_fields = tuple(name for name in expected if name not in observed)
    unexpected_fields = tuple(name for name in observed if name not in expected)
    mismatches: list[WorkflowSchemaMismatch] = []
    for name, expected_dtype in expected.items():
        observed_dtype = observed.get(name)
        if observed_dtype is not None and observed_dtype != expected_dtype:
            mismatches.append(
                WorkflowSchemaMismatch(
                    field=name,
                    expected_dtype=expected_dtype,
                    observed_dtype=observed_dtype,
                )
            )
    return WorkflowSchemaValidationReport(
        schema_report=report,
        expected_schema=expected_schema,
        missing_fields=missing_fields,
        unexpected_fields=unexpected_fields,
        dtype_mismatches=tuple(mismatches),
    )


def _parse_data_quality_checks(
    checks: tuple[str, ...],
) -> tuple[_WorkflowDataQualityCheckSpec, ...] | None:
    if not checks:
        raise ValueError("data-quality checks must not be empty")
    parsed: list[_WorkflowDataQualityCheckSpec] = []
    for check in checks:
        parts = check.split(":", 2)
        if len(parts) < 2:
            return None
        kind = parts[0].strip().lower().replace("-", "_").replace(" ", "_")
        column = parts[1].strip()
        if not column:
            return None
        if kind in {"not_null", "non_null", "required"}:
            if len(parts) != 2:
                return None
            parsed.append(_WorkflowDataQualityCheckSpec("not_null", column, check))
        elif kind == "unique":
            if len(parts) != 2:
                return None
            parsed.append(_WorkflowDataQualityCheckSpec("unique", column, check))
        elif kind in {"regex", "matches"}:
            if len(parts) != 3:
                return None
            pattern = parts[2].strip()
            if not pattern:
                return None
            try:
                re.compile(pattern)
            except re.error:
                return None
            parsed.append(_WorkflowDataQualityCheckSpec("regex", column, check, pattern))
        else:
            return None
    return tuple(parsed)


def default_checks(sample: Sample) -> tuple[_WorkflowDataQualityCheckSpec, ...]:
    return tuple(
        _WorkflowDataQualityCheckSpec("not_null", field.name, f"not_null:{field.name}")
        for field in sample.schema.fields
    )


def classify(
    sample: Sample, checks: tuple[_WorkflowDataQualityCheckSpec, ...], *, quarantine: bool = False,
) -> tuple[WorkflowDataQualityReport, bytes]:
    """Count violations and mark their union without re-exporting or replaying the source."""
    schema, rows = sample
    fields = {field.name: field for field in schema.fields}
    failed = bytearray(len(rows)) if quarantine else None
    results = []
    for spec in checks:
        column = spec.column
        field = fields.get(column)
        if field is None or (spec.kind == "regex" and field.dtype != "utf8"):
            if failed is not None:
                failed[:] = b"\x01" * len(rows)
            message = (f"column {column!r} was not observed" if field is None
                       else "regex data-quality checks require utf8 values")
            results.append(WorkflowDataQualityCheckResult(spec.raw, column, False, len(rows), message))
            continue
        if spec.kind == "not_null":
            count = field.null_count
            if count and failed is not None:
                for index, row in enumerate(rows):
                    if row[column] is None:
                        failed[index] = 1
            message = "null values observed" if count else "all rows are non-null"
        elif spec.kind == "unique":
            first: dict[str, int] = {}
            count = 0
            for index, row in enumerate(rows):
                previous = first.setdefault(repr(row[column]), index)
                if previous != index:
                    # Count duplicates after the first occurrence. Quarantine all
                    # members of each duplicate set, including the first.
                    count += 1
                    if failed is not None:
                        failed[previous] = failed[index] = 1
            message = "duplicate values observed" if count else "all values are unique"
        elif spec.kind == "regex":
            pattern = re.compile(spec.pattern or "")
            count = 0
            for index, row in enumerate(rows):
                if not isinstance(row[column], str) or pattern.search(row[column]) is None:
                    count += 1
                    if failed is not None:
                        failed[index] = 1
            message = "regex mismatches or null values observed" if count else "all values match regex"
        else:
            raise ValueError(f"unsupported data-quality check {spec.kind!r}")
        results.append(WorkflowDataQualityCheckResult(spec.raw, column, count == 0, count, message))
    return WorkflowDataQualityReport(schema, tuple(results)), bytes(failed) if failed is not None else b""
