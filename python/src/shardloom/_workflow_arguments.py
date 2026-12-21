# SPDX-License-Identifier: Apache-2.0
"""Translate the public workflow options at the command boundary."""

from __future__ import annotations

import json
import math
import os
from typing import Mapping, Sequence

from .client import CommandPart, FanoutOutputs, _BoundCommand, _schema_command_arg
from .execution_resources import (
    ExecutionResources, _LocalRequest, local_declaration, local_resources, resource_command_args,
)


class WorkflowArguments:
    """Bind the same command options for route inspection, preparation and execution."""

    def _public_workflow_facade_args(
        self, command: str, surface: str, *, memory_gb: int | None = None,
        memory_bytes: int | None = None, max_parallelism: int | None = None,
        resources: ExecutionResources | None = None, **options,
    ) -> Sequence[CommandPart]:
        # A route can be inspected without allocating an execution grant.
        allocate = local_declaration if command == "route" else local_resources
        allocation = allocate(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )
        return _BoundCommand(self, [command, *workflow_arguments(surface, resources=allocation, **options)])


def workflow_arguments(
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
    allow_overwrite: bool = False,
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
    resources: ExecutionResources | _LocalRequest | None,
    spill: Mapping[str, object] | str | None = None,
) -> list[CommandPart]:
    """Serialize the same workflow for the CLI and the native workflow binder."""
    args: list[CommandPart] = [surface]
    if input_uri is not None:
        args.extend(["--input", str(input_uri)])
    if input_format is not None:
        args.extend(["--input-format", input_format])
    source_schema_arg = _schema_command_arg(source_schema)
    if source_schema_arg is not None:
        args.extend(["--source-schema", source_schema_arg])
    source_bindings_arg = _source_bindings_command_arg(source_bindings)
    if source_bindings_arg is not None:
        args.extend(["--source-bindings", source_bindings_arg])
    if sql_statement is not None:
        args.extend(["--sql", sql_statement])
    if plan_summary is not None:
        args.extend(["--plan", plan_summary])
    args.extend(["--request", requested_output])
    if output_ref is not None:
        args.extend(["--output", str(output_ref)])
    if fanout_outputs is not None:
        from ._write_options import _iter_fanout_outputs

        for fanout_format, fanout_path in _iter_fanout_outputs(fanout_outputs):
            args.extend(["--fanout-output", f"{fanout_format}={fanout_path}"])
    args.extend(["--execution-policy", execution_policy])
    args.extend(["--materialization-policy", materialization_policy])
    args.extend(["--evidence-level", evidence_level])
    if bounded is not None:
        args.extend(["--bounded", "true" if bounded else "false"])
    if allow_overwrite:
        args.append("--allow-overwrite")
    if spill is not None:
        args.extend(["--spill", json.dumps(dict(spill)) if isinstance(spill, Mapping) else spill])
    if native_vortex_operation_family is not None:
        args.extend(["--native-vortex-operation-family", native_vortex_operation_family])
    if native_vortex_right_input is not None:
        args.extend(["--native-vortex-right-input", str(native_vortex_right_input)])
    if vortex_primitive is not None:
        args.extend(["--vortex-primitive", vortex_primitive])
    if vortex_predicate is not None:
        args.extend(["--vortex-predicate", vortex_predicate])
    if vortex_columns is not None:
        args.extend(["--vortex-columns", _columns_arg(vortex_columns)])
    if vortex_source_order_limit is not None:
        args.extend(
            [
                "--vortex-source-order-limit",
                str(_positive_int("vortex_source_order_limit", vortex_source_order_limit)),
            ]
        )
    if vortex_sample_seed is not None:
        args.extend(
            [
                "--vortex-sample-seed",
                str(_non_negative_int("vortex_sample_seed", vortex_sample_seed)),
            ]
        )
    if vortex_sample_fraction is not None:
        args.extend(
            [
                "--vortex-sample-fraction",
                _sample_fraction_arg(vortex_sample_fraction),
            ]
        )
    if vortex_sample_replacement:
        args.append("--vortex-sample-replacement")
    if vortex_sample_weight_column is not None:
        column = str(vortex_sample_weight_column).strip()
        if not column:
            raise ValueError("vortex_sample_weight_column must not be empty")
        args.extend(["--vortex-sample-weight-column", column])
    if vortex_duplicate_keep is not None:
        args.extend(["--vortex-duplicate-keep", _duplicate_keep_arg(vortex_duplicate_keep)])
    if vortex_deduplicate_key_columns is not None:
        args.extend(
            [
                "--vortex-deduplicate-key-columns",
                _columns_arg(vortex_deduplicate_key_columns),
            ]
        )
    if vortex_expression_projection is not None:
        payload = str(vortex_expression_projection).strip()
        if not payload:
            raise ValueError("vortex_expression_projection must not be empty")
        args.extend(["--vortex-expression-projection", payload])
    if vortex_melt_projection is not None:
        payload = str(vortex_melt_projection).strip()
        if not payload:
            raise ValueError("vortex_melt_projection must not be empty")
        args.extend(["--vortex-melt-projection", payload])
    if vortex_explode_projection is not None:
        payload = str(vortex_explode_projection).strip()
        if not payload:
            raise ValueError("vortex_explode_projection must not be empty")
        args.extend(["--vortex-explode-projection", payload])
    if vortex_pivot_projection is not None:
        payload = str(vortex_pivot_projection).strip()
        if not payload:
            raise ValueError("vortex_pivot_projection must not be empty")
        args.extend(["--vortex-pivot-projection", payload])
    if vortex_rolling_window is not None:
        payload = str(vortex_rolling_window).strip()
        if not payload:
            raise ValueError("vortex_rolling_window must not be empty")
        args.extend(["--vortex-rolling-window", payload])
    if vortex_sort_rows is not None:
        payload = str(vortex_sort_rows).strip()
        if not payload:
            raise ValueError("vortex_sort_rows must not be empty")
        args.extend(["--vortex-sort-rows", payload])
    if vortex_aggregate is not None:
        payload = str(vortex_aggregate).strip()
        if not payload:
            raise ValueError("vortex_aggregate must not be empty")
        args.extend(["--vortex-aggregate", payload])
    args.extend(resource_command_args(resources))
    return args


def _source_bindings_command_arg(
    source_bindings: Mapping[str, Mapping[str, object]] | None,
) -> str | None:
    if source_bindings is None:
        return None
    if not isinstance(source_bindings, Mapping):
        raise TypeError("source_bindings must be a mapping")
    if not source_bindings:
        return None
    if len(source_bindings) > 128:
        raise ValueError("source_bindings must contain at most 128 entries")

    normalized: dict[str, dict[str, object]] = {}
    for uri, binding in source_bindings.items():
        if not isinstance(uri, str):
            raise TypeError("source binding URI must be a string")
        if not isinstance(binding, Mapping):
            raise TypeError("each source binding must be a mapping")
        keys = set(binding)
        if keys - {"input_format", "source_schema", "memory_input", "table_snapshot"} or "input_format" not in keys:
            raise ValueError(
                "each source binding requires input_format and optional source_schema, memory_input or table_snapshot"
            )
        input_format = binding["input_format"]
        if not isinstance(input_format, str) or not input_format.strip():
            raise ValueError("source binding input_format must be a non-empty string")
        entry: dict[str, object] = {"input_format": input_format}
        if "table_snapshot" in binding:
            selection = binding["table_snapshot"]
            from ._workflow_io import table_snapshot

            if not isinstance(selection, Mapping):
                raise ValueError("table_snapshot requires an Iceberg, Delta or Hudi selection mapping")
            entry["table_snapshot"] = dict(table_snapshot(input_format, selection))
        schema_arg = _schema_command_arg(binding.get("source_schema"))
        if schema_arg is not None:
            entry["source_schema"] = schema_arg
        memory_input = binding.get("memory_input")
        if input_format == "memory":
            if not uri.startswith("memory://") or schema_arg is not None or not isinstance(memory_input, Mapping):
                raise ValueError("memory sources require a memory URI and a typed memory_input declaration")
            entry["memory_input"] = dict(memory_input)
        elif memory_input is not None:
            raise ValueError("memory_input cannot be attached to a file source")
        normalized[uri] = entry

    value = json.dumps(normalized, separators=(",", ":"), ensure_ascii=False)
    limit = 8 * 1024 * 1024 if any("memory_input" in entry for entry in normalized.values()) else 256 * 1024
    if len(value.encode("utf-8")) > limit:
        raise ValueError(f"serialized source_bindings exceed the {limit}-byte input bound")
    return value


def _columns_arg(columns: str | Sequence[str]) -> str:
    if isinstance(columns, str):
        value = columns
    else:
        values = [str(column) for column in columns]
        if not values:
            raise ValueError("columns must not be empty")
        value = ",".join(values)
    if value.strip() == "":
        raise ValueError("columns must not be empty")
    return value


def _positive_int(name: str, value: int) -> int:
    if value < 1:
        raise ValueError(f"{name} must be >= 1")
    return value


def _non_negative_int(name: str, value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an integer")
    if value < 0:
        raise ValueError(f"{name} must be >= 0")
    return value


def _sample_fraction_arg(value: float) -> str:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError("vortex_sample_fraction must be numeric")
    parsed = float(value)
    if not math.isfinite(parsed) or parsed <= 0 or parsed > 1:
        raise ValueError("vortex_sample_fraction must be finite and in the range (0, 1]")
    return f"{parsed:.12g}"


def _duplicate_keep_arg(value: str) -> str:
    normalized = str(value).strip().lower().replace("_", "-")
    if normalized in {"first", "last"}:
        return normalized
    if normalized in {"false", "all", "none"}:
        return "false"
    raise ValueError("vortex_duplicate_keep must be 'first', 'last', or False")
