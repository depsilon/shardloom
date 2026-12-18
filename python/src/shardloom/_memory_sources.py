# SPDX-License-Identifier: Apache-2.0
"""Admit explicit rows, batches and columnar inputs through the existing client."""

from __future__ import annotations

import ast
import builtins
import hashlib
import json
import math
import os
from typing import Any, Iterable, Mapping, Sequence

from . import query as q
from ._result_schema import python_rows, schema_fields
from .client import ShardLoomClient
from .execution_resources import (
    ExecutionResourceLimits,
    ExecutionResources,
    merge_resource_limits,
    resolve_resources,
)


def from_batches(
    batches: object, *, schema: Mapping[str, object],
    streaming: bool = False, client: ShardLoomClient | None = None, **client_config: object,
) -> q.LazyFrame:
    resolved_client, resources, resource_limits = q._source_configuration(client, client_config, required=False)
    from ._batches import BatchInput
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


def from_pandas(
    dataframe: object,
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    check: bool = False,
    **client_config: object,
) -> q.LazyFrame | q.UnsupportedWorkflowOperationReport:
    resolved_client, resources, resource_limits = q._source_configuration(client, client_config, required=True)
    workflow = q._materialized_boundary_workflow(
        "pandas",
        q._python_object_boundary_ref("pandas", dataframe),
        client=resolved_client,
        engine_mode=engine_mode,
        resources=resources,
        resource_limits=resource_limits,
    )
    rows = q._pandas_like_records(dataframe)
    if rows is None:
        return workflow._unsupported_operation("from-pandas", workflow.uri, check=check)
    try:
        return _memory_rows_source(
            rows,
            client=resolved_client,
            schema=schema,
            engine_mode=engine_mode,
            resources=resources,
            resource_limits=resource_limits,
        )
    except (TypeError, ValueError):
        return workflow._unsupported_operation("from-pandas", workflow.uri, check=check)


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
) -> q.LazyFrame:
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
) -> q.LazyFrame:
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
                  else q._python_object_boundary_ref(kind, source))
        workflow = q._materialized_boundary_workflow(
            kind, target, client=client, engine_mode=mode, resources=resources, resource_limits=limits,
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
    resources = resolve_resources(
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
