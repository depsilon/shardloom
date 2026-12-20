# SPDX-License-Identifier: Apache-2.0
"""Admit explicit rows, batches and columnar inputs through the existing client."""

from __future__ import annotations

import ast
import builtins
import hashlib
import json
import math
import os
from datetime import date, datetime, timedelta
from typing import Any, Iterable, Mapping, Sequence

from . import query as q
from .query import LazyFrame, UnsupportedWorkflowOperationReport
from ._result_schema import python_rows, schema_fields
from .client import ShardLoomClient
from .execution_resources import (
    ExecutionResourceLimits,
    ExecutionResources,
    merge_resource_limits,
    local_resources,
)


def from_rows(
    rows: Sequence[Mapping[str, object]],
    *,
    client: ShardLoomClient | None = None,
    schema: Mapping[str, object] | None = None,
    **client_config: object,
) -> LazyFrame:
    """Declare native rows; use an explicit schema for rich types or empty columns."""
    resolved_client, resources, resource_limits = q._source_configuration(client, client_config, required=True)

    return _memory_rows_source(
        rows,
        client=resolved_client,
        schema=schema,
        resources=resources,
        resource_limits=resource_limits,
    )


def literal_table(
    rows: Sequence[Mapping[str, object]],
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    **client_config: object,
) -> LazyFrame:
    """Declare a literal table for the shared native engine."""

    return from_rows(
        rows,
        schema=schema,
        client=client,
        **client_config,
    )


def dataframe_source_free_projection(
    *expressions: object,
    client: ShardLoomClient | None = None,
    **client_config: object,
) -> LazyFrame:
    """Create a scoped one-row DataFrame-style literal projection.

    Literal values become typed native input. Later expressions and output
    use the same native engine as file-backed DataFrame workflows.
    """
    resolved_client, resources, resource_limits = q._source_configuration(client, client_config, required=True)

    return _memory_rows_source(
        [_dataframe_source_free_projection_row(expressions)],
        client=resolved_client,
        resources=resources,
        resource_limits=resource_limits,
    )


def dataframe_generated_with_column(
    name: object,
    expression: object,
    *,
    client: ShardLoomClient | None = None,
    **client_config: object,
) -> LazyFrame:
    """Create a scoped one-row generated DataFrame with one literal column.

    This admits the narrow source-free `with_column` helper advertised by the
    generated-output capability matrix. It is not broad DataFrame expression
    execution; source-backed native rows and range expressions still use
    `from_rows(...).with_column(...)` and `range(...).with_column(...)`.
    """
    resolved_client, resources, resource_limits = q._source_configuration(client, client_config, required=True)

    column = q._require_non_empty("generated DataFrame column name", name)
    literal = q._generated_literal_expression(expression)
    return _memory_rows_source(
        [{column: literal}],
        client=resolved_client,
        resources=resources,
        resource_limits=resource_limits,
    )


def range(
    start: int,
    end: int,
    *,
    step: int = 1,
    column: str = "value",
    client: ShardLoomClient | None = None,
    **client_config: object,
) -> LazyFrame:
    """Declare a native integer input with an exclusive end for the shared engine."""
    resolved_client, resources, resource_limits = q._source_configuration(client, client_config, required=False)

    normalized_start = _require_range_int("start", start)
    normalized_end = _require_range_int("end", end)
    normalized_step = _require_range_int("step", step)
    if normalized_step == 0:
        raise ValueError("range step must not be zero")
    normalized_column = q._require_non_empty("range column", column)
    return _native_memory_frame(
        {"kind": "range", "start": normalized_start, "end": normalized_end,
         "step": normalized_step, "column": normalized_column, "inclusive": False},
        schema=((normalized_column, "int64"),),
        client=resolved_client,
        resources=resources,
        resource_limits=resource_limits,
    )


def sequence(
    start: int,
    end: int,
    *,
    step: int = 1,
    column: str = "value",
    client: ShardLoomClient | None = None,
    **client_config: object,
) -> LazyFrame:
    """Alias for the native integer range, including its exclusive end."""

    return range(start, end, step=step, column=column, client=client, **client_config)


def calendar(
    start: str | date,
    end: str | date,
    *,
    column: str = "date",
    include_parts: bool = True,
    client: ShardLoomClient | None = None,
    **client_config: object,
) -> LazyFrame:
    """Create a scoped source-free calendar/date dimension for local output.

    Dates are generated in Python with an inclusive `start` and exclusive `end`,
    mirroring `range(start, end)`. ShardLoom writes the generated data to the
    selected local output. No input dataset is read, so the execution details
    contain no source-read validation report.
    """

    resolved_client, resources, resource_limits = q._source_configuration(client, client_config, required=True)
    start_date = _normalize_date("calendar start", start)
    end_date = _normalize_date("calendar end", end)
    if start_date >= end_date:
        raise ValueError("calendar start must be before end")
    column_name = q._require_non_empty("calendar column", column)
    rows = []
    current = start_date
    while current < end_date:
        row: dict[str, object] = {column_name: current.isoformat()}
        if include_parts:
            row.update(
                {
                    "year": current.year,
                    "month": current.month,
                    "day": current.day,
                    "day_of_week": current.isoweekday(),
                }
            )
        rows.append(row)
        current += timedelta(days=1)
    return from_rows(
        rows,
        client=resolved_client,
        resources=resources,
        resource_limits=resource_limits,
    )


def from_arrow_table(
    table: object,
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    check: bool = False,
    **client_config: object,
) -> LazyFrame | UnsupportedWorkflowOperationReport:
    """Create a source from an Arrow-compatible input or retained native result.

    Native transport preserves columnar ownership through the shared input
    adapter; subprocess transport uses the explicit bounded row conversion.
    """

    return _arrow_input_source(
        table, ipc=False, schema=schema, client=client, engine_mode=engine_mode,
        check=check, client_config=client_config,
    )


def from_arrow_ipc(
    source: object,
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    check: bool = False,
    **client_config: object,
) -> LazyFrame | UnsupportedWorkflowOperationReport:
    """Import an Arrow IPC file or stream into a reusable memory source.

    Native transport copies decoded Arrow batches into the receiving allocation.
    A declared type change requests checked input conversion. Process transport
    uses the bounded row declaration. Use read_arrow_ipc for a lazy file scan.
    """

    return _arrow_input_source(
        source, ipc=True, schema=schema, client=client, engine_mode=engine_mode,
        check=check, client_config=client_config,
    )


def _normalize_date(name: str, value: str | date) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if not isinstance(value, str):
        raise TypeError(f"{name} must be a date or ISO date string")
    text = value.strip()
    if not text:
        raise ValueError(f"{name} must not be empty")
    try:
        return date.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(f"{name} must be an ISO date string like YYYY-MM-DD") from exc


def _require_range_int(name: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"range {name} must be an integer")
    return value


def from_batches(
    batches: object, *, schema: Mapping[str, object],
    streaming: bool = False, client: ShardLoomClient | None = None, **client_config: object,
) -> LazyFrame:
    """Declare native input in batches of up to 2,048 rows.

    Each batch is a sequence of row mappings. Schema is explicit and supports
    exact numeric widths, decimal, binary, temporal and nested native types.
    Input is pulled at execution;
    pass a factory for repeated calls, or an iterable for one execution. Total
    input has no fixed batch-count or field-count ceiling. Schema metadata and
    native payloads share the query memory grant; each transport frame remains
    bounded. The default resident mode retains all native input under that grant.
    ``streaming=True`` admits distinct finite batch sources through
    filters/projections, sorting, aggregation, joins, analytic windows, set
    operations, dynamic pivot and limits, alongside ordinary file or resident
    sources. Existing unary stages also compose:
    distinct, deduplication, duplicate masks, tail, sampling, scalar rewrites,
    melt, explode and rolling.
    Incremental results, bounded small collection and all eight existing local
    writers (Vortex, Parquet, Arrow IPC, Avro, ORC, JSON, JSONL and CSV) are
    admitted under each writer's existing type, fidelity and feature limits. A
    single output streams directly. Multiple outputs consume each producer once
    and execute the plan once, then use credited native result replay under the
    same memory grant and explicit spill policy. This is distinct from
    repeated-source replay. All producers must end, and all writers and owned
    spill cleanup must succeed before publication. Local multi-file publication
    is not group-atomic and retains existing partial-publication diagnostics.
    Limits drain and validate every source. Stateful work shares the query grant;
    ordering, aggregation, joins, windows, pivot, distinct set membership and
    relational distinct/deduplication/duplicate-mask state can use explicit
    native spill. Future-dependent duplicate masks can spill row identities.
    Unknown-bound fractional sampling without replacement and fixed/fractional
    sampling with replacement can spill their weighted or unweighted populations.
    Relational IN, EXISTS and quantified ANY/ALL subquery membership/index state
    can also use explicit native spill, including correlated parameters. These
    state owners are separate from source and result replay. Fixed-count and
    known-bound fractional sampling without replacement remain resident under
    credits. Oversized unsupported state fails explicitly.
    Unsupported operator families reject before consumption. A factory is still
    required for repeated executions.
    Results remain provisional until every producer ends and final validation
    succeeds.
    """
    resolved_client, resources, resource_limits = q._source_configuration(client, client_config, required=False)
    from ._batch_input import BatchInput
    from ._input_schema import normalize_schema, schema_hints, wire_schema
    from uuid import uuid4

    if not isinstance(streaming, bool):
        raise TypeError("streaming must be a bool")
    fields = normalize_schema(schema)
    if not fields:
        raise ValueError("batch schema requires nonempty distinct fields")
    declared = wire_schema(fields)
    source = BatchInput(batches, declared, types=fields)
    return q.LazyFrame(
        source=q.WorkflowSource("memory", "memory://batches/" + uuid4().hex, schema_hints(fields),
                              (("kind", "batches"), ("schema", declared), ("streaming", streaming)), source),
        client=resolved_client,
        resources=resources,
        resource_limits=resource_limits,
    )


def _python_object_boundary_ref(kind: str, value: object) -> str:
    value_type = type(value)
    return f"{kind}:{value_type.__module__}.{value_type.__qualname__}"


def _pandas_like_records(dataframe: object) -> Sequence[Mapping[str, object]] | None:
    to_dict = getattr(dataframe, "to_dict", None)
    if not callable(to_dict):
        return None
    try:
        rows = to_dict(orient="records")
    except TypeError:
        rows = to_dict("records")
    return rows if _is_mapping_sequence(rows) else None


def _is_mapping_sequence(value: object) -> bool:
    return (
        isinstance(value, Sequence)
        and not isinstance(value, (str, bytes, bytearray))
        and all(isinstance(row, Mapping) for row in value)
    )


def from_pandas(
    dataframe: object,
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    check: bool = False,
    **client_config: object,
) -> LazyFrame | UnsupportedWorkflowOperationReport:
    """Create a scoped generated-row source from a pandas DataFrame-like object."""
    resolved_client, resources, resource_limits = q._source_configuration(client, client_config, required=True)
    mode = q._normalize_engine_mode(engine_mode)
    rows = _pandas_like_records(dataframe)
    if rows is not None:
        try:
            return _memory_rows_source(
                rows, client=resolved_client, schema=schema, engine_mode=mode,
                resources=resources, resource_limits=resource_limits,
            )
        except (TypeError, ValueError):
            pass
    target = _python_object_boundary_ref("pandas", dataframe)
    workflow = LazyFrame(
        q.WorkflowSource("pandas", target), resolved_client, engine_mode=mode,
        resources=resources, resource_limits=resource_limits,
    )
    return workflow._unsupported_operation("from-pandas", target, check=check)


def _native_input_frame(owner, *, client, engine_mode, resources, resource_limits, schema=None):
    from ._input_schema import normalize_schema, schema_hints
    from uuid import uuid4

    fields = schema_fields(owner.schema_json, "vortex.dtype.serde.v1")
    if schema is not None and normalize_schema(schema) != fields:
        raise ValueError("declared schema differs from the native columnar input schema")
    return q.LazyFrame(
        source=q.WorkflowSource("memory", "memory://native/" + uuid4().hex,
                              schema_hints(fields), native_input=owner),
        client=client, engine_mode=q._normalize_engine_mode(engine_mode),
        resources=resources, resource_limits=resource_limits,
    )


def from_vortex_ipc(
    array_message: bytes,
    *,
    dtype_message: bytes,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    **client_config: object,
) -> LazyFrame:
    """Import one IPC record for the pinned Vortex provider using native transport.

    Pass complete framed array and dtype messages as immutable bytes. Their
    combined size must not exceed 64 MiB. Intake validates the supported schema
    and encoding tree, discards wire statistics and copies into the receiving
    allocation. The resulting source can serve multiple native queries.
    """
    resolved_client, resources, resource_limits = q._source_configuration(client, client_config, required=True)
    if resolved_client.transport != "native":
        raise ValueError("from_vortex_ipc requires transport='native'; use read_vortex for a native file")
    if type(array_message) is not bytes or type(dtype_message) is not bytes:
        raise TypeError("from_vortex_ipc requires complete array_message and dtype_message bytes")
    mode = q._normalize_engine_mode(engine_mode)
    owner = resolved_client._native_backend_for(resources).from_vortex_ipc(
        array_message, dtype_message, resources,
    )
    return _native_input_frame(
        owner, client=resolved_client, engine_mode=mode,
        resources=resources, resource_limits=resource_limits,
    )


def _selected_sample_frame(
    frame: q.LazyFrame,
    result: q.Result,
    flags: bytes,
    rows: tuple[Mapping[str, Any], ...],
    allocation: ExecutionResources,
) -> q.LazyFrame:
    """Admit one completed selection through the result's existing input boundary."""
    if result.native_result is not None:
        backend = frame.client._native_backend_for(allocation)
        owner = backend.selected_result(result.native_result, flags, allocation)
        return _native_input_frame(
            owner, client=frame.client, engine_mode=frame.engine_mode,
            resources=allocation, resource_limits=frame.resource_limits,
        )
    # The process transport has already delivered typed rows. Only the
    # selected rows cross that boundary again. Never reopen the input.
    fields = result.result_schema
    return _memory_rows_source(
        tuple(python_rows(rows, fields)), schema=dict(fields), client=frame.client,
        engine_mode=frame.engine_mode, resources=allocation, resource_limits=frame.resource_limits,
    )


def from_result(
    result: object,
    *,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    **client_config: object,
) -> LazyFrame:
    """Admit completed ShardLoom data without an Arrow or row round trip in process.

    Native owners and credits are preserved by the existing native admission
    boundary. Moving a process result uses an explicit typed Python payload
    conversion; no cross-process zero-copy claim is made.
    """
    from ._batches import ResultBatch
    from ._native_backend import NativeResultBatch
    from .session import SessionSqlResult

    resolved_client, resources, resource_limits = q._source_configuration(client, client_config, required=True)
    mode = q._normalize_engine_mode(engine_mode)
    if type(result) is SessionSqlResult:
        result = result.report
    if resolved_client.transport == "native":
        backend = resolved_client._native_backend_for(resources)
        if type(result) is backend.module.Result or type(result) is backend.module.ColumnarBatch:
            owner = backend.from_arrow(result, resources)
            return _native_input_frame(owner, client=resolved_client, engine_mode=mode,
                                       resources=resources, resource_limits=resource_limits)
        if (type(result) is q.Result or type(result) is NativeResultBatch) and result.native_result is not None:
            owner = backend.from_arrow(result, resources)
            return _native_input_frame(owner, client=resolved_client, engine_mode=mode,
                                       resources=resources, resource_limits=resource_limits)
    if not any(type(result) is candidate for candidate in (q.Result, ResultBatch, NativeResultBatch)):
        raise TypeError("from_result requires a completed ShardLoom Result or result batch")
    if isinstance(result, q.Result) and (result.is_error or result.operation != "collect"):
        raise ValueError("from_result requires successful collected data, not a write or error receipt")
    schema = dict(result.result_schema)
    return _memory_rows_source(result.python_objects, schema=schema, client=resolved_client,
                               engine_mode=mode, resources=resources, resource_limits=resource_limits)


def _arrow_input_source(
    source: object,
    *,
    ipc: bool,
    schema: Mapping[str, object] | None,
    client: ShardLoomClient | None,
    engine_mode: str,
    check: bool,
    client_config: Mapping[str, object],
) -> q.LazyFrame | q.UnsupportedWorkflowOperationReport:
    """Select the decoder at the input edge, then use the transport's memory owner."""
    from contextlib import ExitStack

    client, resources, limits = q._source_configuration(client, client_config, required=True)
    mode = q._normalize_engine_mode(engine_mode)

    def unsupported(reason: str | None = None) -> q.UnsupportedWorkflowOperationReport:
        kind = "arrow_ipc" if ipc else "arrow_table"
        target = (os.fsdecode(source) if ipc and isinstance(source, (str, os.PathLike))
                  else _python_object_boundary_ref(kind, source))
        workflow = LazyFrame(
            q.WorkflowSource(kind, target), client, engine_mode=mode,
            resources=resources, resource_limits=limits,
        )
        return workflow._unsupported_operation(
            "from-arrow-ipc" if ipc else "from-arrow-table", reason or workflow.uri, check=check,
        )

    pa = q._optional_module("pyarrow") if ipc else None
    if ipc and pa is None:
        return unsupported("missing optional dependency: pyarrow")
    if getattr(client, "transport", "subprocess") == "native":
        backend = client._native_backend_for(resources)
        with ExitStack() as files:
            producer = source
            if ipc:
                from ._arrow_ipc import IpcInput
                producer = IpcInput(source, pa, files, schema)
            try:
                owner = backend.from_arrow(producer, resources)
            except (OSError, TypeError, ValueError):
                if ipc:
                    return unsupported()
                raise
        return _native_input_frame(
            owner, schema=schema, client=client, engine_mode=mode, resources=resources, resource_limits=limits,
        )

    from ._arrow_ipc import read_rows
    if not ipc and getattr(source, "schema", None) is not None:
        pa = q._optional_module("pyarrow")
    try:
        rows, schema = read_rows(source, pa, ipc=ipc, schema=schema)
        return _memory_rows_source(
            rows, client=client, schema=schema, engine_mode=mode, resources=resources, resource_limits=limits,
        )
    except (OSError, TypeError, ValueError):
        return unsupported()


def _memory_rows_source(
    rows: Sequence[Mapping[str, object]],
    *,
    client: ShardLoomClient,
    schema: Mapping[str, object] | None = None,
    engine_mode: str = "auto",
    resources: ExecutionResources | None = None,
    resource_limits: ExecutionResourceLimits | None = None,
) -> q.LazyFrame:
    """Declare bounded native rows without executing any expressions."""
    limits = merge_resource_limits(resource_limits, getattr(client, "resource_limits", None))
    resources = local_resources(
        resources=resources, inherited=getattr(client, "resources", None), limits=limits,
    )
    limits = merge_resource_limits(limits, resources.limits)
    if getattr(client, "transport", "subprocess") == "native":
        owner = client._native_backend_for(resources).from_rows(rows, schema, resources)
        return _native_input_frame(
            owner, client=client, engine_mode=engine_mode, resources=resources, resource_limits=limits,
        )
    from ._input_schema import MAX_PROCESS_ROWS, encode_cell, normalize_schema, schema_hints, wire_schema
    from ._result_schema import ResultType
    if isinstance(rows, (str, bytes, bytearray)) or not isinstance(rows, Sequence):
        raise TypeError("rows must be a sequence of mappings")
    if len(rows) > MAX_PROCESS_ROWS:
        raise ValueError("native row input exceeds 65,536 rows")
    declared = normalize_schema(schema)
    if declared:
        columns = tuple(name for name, _ in declared)
    elif rows and isinstance(rows[0], Mapping):
        columns = tuple(rows[0])
    elif rows:
        raise TypeError("rows must contain mappings")
    else:
        raise ValueError("empty row input requires an explicit schema")
    if not columns:
        raise ValueError("native row input requires at least one column")
    if any(not isinstance(name, str) for name in columns):
        raise TypeError("row column names must be strings")
    if any(not name or len(name.encode("utf-8")) > 256 for name in columns):
        raise ValueError("row column names must contain 1..=256 UTF8 bytes")
    keys = set(columns)
    for index, row in enumerate(rows):
        if not isinstance(row, Mapping):
            raise TypeError(f"row {index} is not a mapping")
        if set(row) != keys:
            raise ValueError("all rows must match the declared column names")
    if declared:
        fields = declared
    else:
        fields = tuple((name, ResultType(_infer_memory_column_type(row[name] for row in rows), True))
                       for name in columns)
    declared_fields = wire_schema(fields)
    encoded_rows = tuple(tuple(encode_cell(dtype, row[name]) for name, dtype in fields) for row in rows)
    return _native_memory_frame(
        {"kind": "rows", "schema": declared_fields, "rows": encoded_rows},
        schema=schema_hints(fields), client=client, engine_mode=engine_mode, resources=resources,
        resource_limits=limits,
    )


def _infer_memory_column_type(values: Iterable[object]) -> str:
    kinds = {q._memory_value_type(value) for value in values if value is not None}
    if not kinds:
        return "bool"
    if kinds <= {"int64", "float64"}:
        return "float64" if "float64" in kinds else "int64"
    if len(kinds) == 1:
        return next(iter(kinds))
    raise TypeError("row values in a column must share one scalar type")


def _native_memory_frame(
    declaration: Mapping[str, object], *, schema: tuple[tuple[str, str], ...],
    client: ShardLoomClient, engine_mode: str = "auto",
    resources: ExecutionResources | None = None,
    resource_limits: ExecutionResourceLimits | None = None,
) -> q.LazyFrame:
    payload = json.dumps(declaration, sort_keys=True, ensure_ascii=False).encode("utf-8")
    if len(payload) > 8 * 1024 * 1024:
        raise ValueError("native memory declaration exceeds 8 MiB")
    uri = "memory://input/" + hashlib.sha256(payload).hexdigest()
    return q.LazyFrame(
        source=q.WorkflowSource("memory", uri, schema, tuple(declaration.items())),
        client=client, engine_mode=q._normalize_engine_mode(engine_mode), resources=resources,
        resource_limits=resource_limits,
    )


def _memory_value(value_type: str, value: object) -> str:
    if value_type == "bool":
        if not isinstance(value, bool):
            raise TypeError("native bool columns must contain only bool values")
        return "true" if value else "false"
    if value_type == "int64":
        if isinstance(value, bool) or not isinstance(value, int):
            raise TypeError("native int64 columns must contain only int values")
        if not -(1 << 63) <= value < (1 << 63):
            raise ValueError("native row integers must fit int64")
        return str(value)
    if value_type == "float64":
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise TypeError("native float64 columns must contain only numeric values")
        if isinstance(value, int) and builtins.abs(value) > (1 << 53):
            raise ValueError("integer-to-float row conversion exceeds the exact integer range")
        numeric = float(value)
        if not math.isfinite(numeric):
            raise ValueError("float native row values must be finite")
        return str(numeric)
    if value_type == "utf8":
        if not isinstance(value, str):
            raise TypeError("native utf8 columns must contain only str values")
        return value
    raise ValueError(f"unsupported native input value type {value_type!r}")


def _dataframe_source_free_projection_row(
    expressions: tuple[object, ...],
) -> dict[str, object]:
    if not expressions:
        raise ValueError("DataFrame source-free projection must include at least one expression")
    if len(expressions) == 1 and isinstance(expressions[0], Mapping):
        row: dict[str, object] = {}
        for raw_name, raw_value in expressions[0].items():
            name = q._normalize_output_column_name(raw_name)
            if name in row:
                raise ValueError("DataFrame source-free projection aliases must be unique")
            q._memory_value_type(raw_value)
            row[name] = raw_value
        if not row:
            raise ValueError("DataFrame source-free projection mapping must not be empty")
        return row

    row = {}
    for expression in expressions:
        name, value = _dataframe_source_free_projection_item(expression)
        if name in row:
            raise ValueError("DataFrame source-free projection aliases must be unique")
        row[name] = value
    return row


def _dataframe_source_free_projection_item(expression: object) -> tuple[str, object]:
    if (
        isinstance(expression, Sequence)
        and not isinstance(expression, (str, bytes, bytearray))
        and len(expression) == 2
    ):
        name = q._normalize_output_column_name(expression[0])
        value = expression[1]
        if isinstance(value, str) and value.strip().startswith("lit("):
            value = q._generated_literal_expression(value)
        else:
            q._memory_value_type(value)
        return name, value
    if isinstance(expression, str):
        return _parse_dataframe_literal_alias_expression(expression)
    raise TypeError(
        "DataFrame source-free projection expressions must be mappings, "
        "(alias, literal) pairs, or lit(...).alias(...) strings"
    )


def _parse_dataframe_literal_alias_expression(expression: str) -> tuple[str, object]:
    text = expression.strip()
    if not text:
        raise ValueError("DataFrame source-free projection expression must not be empty")
    try:
        parsed = ast.parse(text, mode="eval").body
    except SyntaxError as exc:
        raise ValueError(
            "DataFrame source-free projection strings must use lit(...).alias('name')"
        ) from exc
    if not (
        isinstance(parsed, ast.Call)
        and isinstance(parsed.func, ast.Attribute)
        and parsed.func.attr == "alias"
        and isinstance(parsed.func.value, ast.Call)
        and isinstance(parsed.func.value.func, ast.Name)
        and parsed.func.value.func.id == "lit"
        and len(parsed.func.value.args) == 1
        and not parsed.func.value.keywords
        and len(parsed.args) == 1
        and not parsed.keywords
    ):
        raise ValueError(
            "DataFrame source-free projection strings must use lit(...).alias('name')"
        )
    alias_node = parsed.args[0]
    if not isinstance(alias_node, ast.Constant) or not isinstance(alias_node.value, str):
        raise ValueError("DataFrame source-free projection alias must be a string literal")
    try:
        value = ast.literal_eval(parsed.func.value.args[0])
    except (SyntaxError, ValueError) as exc:
        raise ValueError(
            "DataFrame source-free projection lit(...) must contain a bool, int, float, or string literal"
        ) from exc
    q._memory_value_type(value)
    return q._normalize_output_column_name(alias_node.value), value
