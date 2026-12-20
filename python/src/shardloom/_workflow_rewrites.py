# SPDX-License-Identifier: Apache-2.0
"""Checked scalar, index and replacement declarations for the shared frame."""

from __future__ import annotations

import ast
import json
import math
import re
from dataclasses import replace as _dataclass_replace
from decimal import Decimal
from typing import Mapping, Sequence

from . import query as q
from . import _workflow_columns
from ._temporal import parse_temporal_declaration


def fillna(
    source_frame: q.LazyFrame, /,
    value: object | None = None,
    *,
    axis: object | None = None,
    inplace: bool = False,
    method: object | None = None,
    limit: object | None = None,
    check: bool = False,
    **kwargs: object,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    target_ref = _normalize_fillna_target(
        value,
        axis=axis,
        inplace=inplace,
        method=method,
        limit=limit,
        kwargs=kwargs,
    )
    if (
        not kwargs
        and value is None
        and _workflow_columns.normalize_dropna_axis(axis) == "rows"
        and not inplace
        and (method_name := _normalize_fill_method(method)) == "ffill"
    ):
        fill_limit = _normalize_optional_positive_int("fillna limit", limit)
        payload = _forward_fill_null_expression_project_payload(source_frame, fill_limit)
        if payload is not None:
            return source_frame._append(q.WorkflowOperation("expression_project", (payload,)))
    if (
        not kwargs
        and method is None
        and limit is None
        and _workflow_columns.normalize_dropna_axis(axis) in {"rows", "columns"}
        and not inplace
    ):
        result = _workflow_columns.replace(source_frame, "fillna", value)
        if result is not None:
            return result
    return source_frame._unsupported_operation("fillna", target_ref, check=check)


def fill_null(
    source_frame: q.LazyFrame, /,
    value: object | None = None,
    *,
    axis: object | None = None,
    inplace: bool = False,
    method: object | None = None,
    limit: object | None = None,
    check: bool = False,
    **kwargs: object,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    return source_frame.fillna(
        value,
        axis=axis,
        inplace=inplace,
        method=method,
        limit=limit,
        check=check,
        **kwargs,
    )


_VORTEX_TINY_NULL_PREDICATE_RE = re.compile(
    r"^\s*([A-Za-z_][A-Za-z0-9_]*)\s+IS\s+(NOT\s+)?NULL\s*$",
    re.IGNORECASE,
)
_VORTEX_TINY_INT_COMPARE_RE = re.compile(
    r"^\s*([A-Za-z_][A-Za-z0-9_]*)\s*(=|>=|<=|>|<)\s*(-?\d+)\s*$"
)
_VORTEX_TINY_COMPACT_RE = re.compile(
    r"^\s*(is_null|is_not_null):([A-Za-z_][A-Za-z0-9_]*)\s*$"
    r"|^\s*(eq|gt|gte|lt|lte):([A-Za-z_][A-Za-z0-9_]*):(-?\d+)\s*$"
)


def _mask_predicate(predicate: str) -> tuple[str, str] | None:
    """Return the native predicate and target column from the same match."""
    text = predicate.strip()
    compact = _VORTEX_TINY_COMPACT_RE.fullmatch(text)
    if compact:
        return text, compact.group(2) or compact.group(4)
    null = _VORTEX_TINY_NULL_PREDICATE_RE.fullmatch(text)
    if null:
        column = null.group(1)
        op = "is_not_null" if null.group(2) else "is_null"
        return f"{op}:{column}", column
    comparison = _VORTEX_TINY_INT_COMPARE_RE.fullmatch(text)
    if comparison is None:
        return None
    column, operator, value = comparison.groups()
    op = {"=": "eq", ">": "gt", ">=": "gte", "<": "lt", "<=": "lte"}[operator]
    return f"{op}:{column}:{value}", column


def mask(
    source_frame: q.LazyFrame, /,
    cond: object,
    other: object | None = None,
    *,
    axis: object | None = None,
    inplace: bool = False,
    level: object | None = None,
    check: bool = False,
    **kwargs: object,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    target_ref = _normalize_mask_target(
        cond=cond,
        other=other,
        axis=axis,
        inplace=inplace,
        level=level,
        kwargs=kwargs,
    )
    if (
        not kwargs
        and _workflow_columns.normalize_dropna_axis(axis) == "rows"
        and not inplace
        and level is None
    ):
        lowered = _mask_predicate(q._predicate_sql(cond))
        if lowered is not None:
            predicate, target_column = lowered
            payload = _expression_project_payload(
                source_frame, (
                    {
                        "kind": "mask_scalar",
                        "target_column": target_column,
                        "predicate": predicate,
                        "replacement": other,
                    },
                ),
                required_columns=(target_column,),
            )
            if payload is not None:
                return source_frame._append(q.WorkflowOperation("expression_project", (payload,)))
    return source_frame._unsupported_operation("mask", target_ref, check=check)


def replace(
    source_frame: q.LazyFrame, /,
    to_replace: object | None = None,
    value: object | None = None,
    *,
    regex: bool = False,
    inplace: bool = False,
    method: object | None = None,
    limit: object | None = None,
    check: bool = False,
    **kwargs: object,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    target_ref = _normalize_replace_target(
        to_replace=to_replace,
        value=value,
        regex=regex,
        inplace=inplace,
        method=method,
        limit=limit,
        kwargs=kwargs,
    )
    if (
        not kwargs
        and not inplace
        and method is None
        and limit is None
        and to_replace is not None
    ):
        rewrite_specs = (
            _regex_replace_rewrite_specs(source_frame, to_replace, value)
            if regex
            else _replace_rewrite_specs(source_frame, to_replace, value)
        )
        if rewrite_specs is not None:
            payload = _expression_project_payload(
                source_frame, rewrite_specs,
                required_columns=tuple(
                    str(spec["target_column"]) for spec in rewrite_specs
                ),
            )
            if payload is not None:
                return source_frame._append(q.WorkflowOperation("expression_project", (payload,)))
    return source_frame._unsupported_operation("replace", target_ref, check=check)


def eval(
    source_frame: q.LazyFrame, /,
    expr: object,
    *,
    check: bool = False,
    **kwargs: object,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    target_ref = _normalize_eval_target(expr, kwargs)
    if not kwargs:
        rewrite_specs = _eval_numeric_scalar_assignment_rewrites(
            expr, allow_zero_division=source_frame.client.float_policy == "extended"
        )
        if rewrite_specs is not None:
            target_columns = tuple(
                str(rewrite_spec["target_column"])
                for rewrite_spec in rewrite_specs
            )
            payload = _expression_project_payload(
                source_frame, rewrite_specs,
                required_columns=target_columns,
            )
            if payload is not None:
                return source_frame._append(q.WorkflowOperation("expression_project", (payload,)))
    return source_frame._unsupported_operation("eval", target_ref, check=check)


def _workflow_index_columns(operations: Sequence[q.WorkflowOperation]) -> tuple[str, ...]:
    """Return the explicit ShardLoom index columns, if the lazy plan records them."""

    for operation in reversed(operations):
        if operation.kind == "set_index":
            return operation.values
    return ()


def set_index(
    source_frame: q.LazyFrame, /,
    keys: object,
    *,
    drop: bool = True,
    check: bool = False,
    **kwargs: object,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    target_ref = _normalize_index_target(
        "set_index",
        keys=keys,
        drop=drop,
        kwargs=kwargs,
    )
    index_columns = _normalize_index_columns(keys)
    if drop is False and not kwargs:
        return source_frame._append(q.WorkflowOperation("set_index", index_columns))
    return source_frame._unsupported_operation("set-index", target_ref, check=check)


def reset_index(
    source_frame: q.LazyFrame, /,
    *,
    check: bool = False,
    **kwargs: object,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    if kwargs == {"drop": True}:
        return _without_index_metadata(source_frame)
    if not kwargs or kwargs == {"drop": False}:
        indexed = _with_row_number(source_frame)
        if indexed is not None:
            return indexed[0]
        if _workflow_index_columns(source_frame.operations):
            return _without_index_metadata(source_frame)
    target_ref = _normalize_index_target("reset_index", keys=None, kwargs=kwargs)
    return source_frame._unsupported_operation("reset-index", target_ref, check=check)


def sort_index(
    source_frame: q.LazyFrame, /,
    *,
    ascending: bool = True,
    check: bool = False,
    **kwargs: object,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    if not kwargs:
        index_columns = _workflow_index_columns(source_frame.operations)
        if index_columns:
            return source_frame.sort(*index_columns, descending=not ascending, check=check)
        if ascending is True:
            return source_frame
    target_ref = _normalize_sort_index_target(ascending=ascending, kwargs=kwargs)
    return source_frame._unsupported_operation("sort-index", target_ref, check=check)


def _expression_project_projection_columns(
    source_frame: q.LazyFrame, /,
    required_columns: tuple[str, ...],
) -> tuple[str, ...] | None:
    projection_columns = source_frame._unary_projection_columns()
    if projection_columns is None:
        return None
    required = tuple(dict.fromkeys(required_columns))
    if any(not q._is_sql_identifier(column) for column in required):
        return None
    if projection_columns != ("*",) and any(column not in projection_columns for column in required):
        return None
    return projection_columns


def _expression_project_payload(
    source_frame: q.LazyFrame, /,
    rewrite_specs: tuple[Mapping[str, object], ...],
    *,
    required_columns: tuple[str, ...],
) -> str | None:
    projection_columns = _expression_project_projection_columns(source_frame, required_columns)
    if projection_columns is None:
        return None
    # Declared source types remain hints only while stages preserve those
    # fields. Derived expressions bind their types in the native executor.
    schema = source_frame.source.schema_map if all(
        operation.kind in {"filter", "select", "set_index", "sort", "limit", "tail", "sample", "distinct", "drop_duplicates"}
        and (operation.kind != "select" or all(q._is_sql_identifier(value) for value in operation.values))
        for operation in source_frame.operations
    ) else {}
    rewrites: list[dict[str, object]] = []
    for spec in rewrite_specs:
        kind = str(spec.get("kind", "")).strip()
        target_column = str(spec.get("target_column", "")).strip()
        all_fields = kind == "forward_fill_null" and target_column == "*"
        if not kind or not (all_fields or q._is_sql_identifier(target_column)):
            return None
        if kind == "row_number":
            start = spec.get("start", 0)
            if isinstance(start, bool) or not isinstance(start, int) or start < 0:
                return None
            rewrites.append(
                {
                    "kind": "row_number",
                    "target_column": target_column,
                    "start": start,
                }
            )
            continue
        target_dtype = schema.get(target_column)
        if kind == "mask_scalar":
            predicate = str(spec.get("predicate", "")).strip()
            replacement = _vortex_expression_scalar_payload(
                spec.get("replacement"),
                target_dtype=target_dtype,
            )
            if not predicate or replacement is None:
                return None
            rewrites.append(
                {
                    "kind": "mask_scalar",
                    "target_column": target_column,
                    "predicate": predicate,
                    "replacement": replacement,
                }
            )
        elif kind == "replace_scalar":
            to_replace = _vortex_expression_scalar_payload(
                spec.get("to_replace"),
                target_dtype=target_dtype,
                allow_null=False,
            )
            replacement = _vortex_expression_scalar_payload(
                spec.get("replacement"),
                target_dtype=target_dtype,
            )
            if to_replace is None or replacement is None:
                return None
            rewrites.append(
                {
                    "kind": "replace_scalar",
                    "target_column": target_column,
                    "to_replace": to_replace,
                    "replacement": replacement,
                }
            )
        elif kind == "regex_replace_scalar":
            dtype = target_dtype.strip().lower().replace("-", "_") if target_dtype else None
            pattern = spec.get("pattern")
            replacement = spec.get("replacement")
            if (
                dtype not in {None, "utf8", "string", "str"}
                or not isinstance(pattern, str)
                or pattern == ""
                or not isinstance(replacement, str)
            ):
                return None
            rewrites.append(
                {
                    "kind": "regex_replace_scalar",
                    "target_column": target_column,
                    "pattern": pattern,
                    "replacement": replacement,
                }
            )
        elif kind == "numeric_scalar_arithmetic":
            operator = str(spec.get("operator", "")).strip()
            if operator not in {"+", "-", "*", "/"}:
                return None
            operand = _vortex_expression_scalar_payload(
                spec.get("operand"),
                target_dtype=target_dtype,
                allow_null=False,
            )
            if operand is None:
                return None
            rewrites.append(
                {
                    "kind": "numeric_scalar_arithmetic",
                    "target_column": target_column,
                    "operator": operator,
                    "operand": operand,
                }
            )
        elif kind == "forward_fill_null":
            limit = spec.get("limit")
            rewrite: dict[str, object] = {
                "kind": "forward_fill_null",
                "target_column": target_column,
            }
            if limit is not None:
                if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
                    return None
                rewrite["limit"] = limit
            rewrites.append(rewrite)
        else:
            return None
    if not rewrites:
        return None
    payload = {
        # Any explicit selection has already been applied by the parent.
        # Omitted file hints must never narrow the input of a rewrite.
        "columns": "*",
        "rewrites": rewrites,
    }
    return json.dumps(payload, sort_keys=True, separators=(",", ":"))


def _without_index_metadata(source_frame: q.LazyFrame, /) -> "q.LazyFrame":
    if not _workflow_index_columns(source_frame.operations):
        return source_frame
    operations = tuple(op for op in source_frame.operations if op.kind != "set_index")
    return _dataclass_replace(source_frame, operations=operations)


def _with_row_number(source_frame: q.LazyFrame, /) -> tuple["q.LazyFrame", str] | None:
    base = _without_index_metadata(source_frame)
    columns = base._unary_projection_columns()
    if columns is None:
        return None
    target = "index" if "index" not in columns else "__shardloom_row_number"
    payload = _expression_project_payload(
        base, ({"kind": "row_number", "target_column": target, "start": 0},),
        required_columns=(),
    )
    if payload is None:
        return None
    return base._append(q.WorkflowOperation("expression_project", (payload,))), target


def _forward_fill_null_expression_project_payload(
    source_frame: q.LazyFrame, /,
    limit: int | None,
) -> str | None:
    return _expression_project_payload(
        source_frame, ({"kind": "forward_fill_null", "target_column": "*", "limit": limit},),
        required_columns=(),
    )


def _replace_rewrite_specs(
    source_frame: q.LazyFrame, /,
    to_replace: object,
    value: object,
) -> tuple[Mapping[str, object], ...] | None:
    projection_columns = _expression_project_projection_columns(source_frame, ())
    if projection_columns is None:
        return None
    specs: list[Mapping[str, object]] = []
    if isinstance(to_replace, Mapping):
        if not to_replace:
            return None
        replacement_map = value if isinstance(value, Mapping) else None
        for raw_column, old_value in to_replace.items():
            column = str(raw_column).strip()
            if not q._is_sql_identifier(column) or (
                projection_columns != ("*",) and column not in projection_columns
            ):
                return None
            if isinstance(old_value, Mapping) and value is None:
                if not old_value:
                    return None
                for nested_old, nested_new in old_value.items():
                    specs.append(
                        {
                            "kind": "replace_scalar",
                            "target_column": column,
                            "to_replace": nested_old,
                            "replacement": nested_new,
                        }
                    )
                continue
            if replacement_map is not None:
                if raw_column not in replacement_map and column not in replacement_map:
                    return None
                new_value = replacement_map.get(raw_column, replacement_map.get(column))
            else:
                new_value = value
            specs.append(
                {
                    "kind": "replace_scalar",
                    "target_column": column,
                    "to_replace": old_value,
                    "replacement": new_value,
                }
            )
        return tuple(specs)
    if len(projection_columns) != 1:
        return None
    return (
        {
            "kind": "replace_scalar",
            "target_column": projection_columns[0],
            "to_replace": to_replace,
            "replacement": value,
        },
    )


def _regex_replace_rewrite_specs(
    source_frame: q.LazyFrame, /,
    to_replace: object,
    value: object,
) -> tuple[Mapping[str, object], ...] | None:
    projection_columns = _expression_project_projection_columns(source_frame, ())
    if projection_columns is None:
        return None
    specs: list[Mapping[str, object]] = []
    if isinstance(to_replace, Mapping):
        if not to_replace:
            return None
        replacement_map = value if isinstance(value, Mapping) else None
        for raw_column, pattern in to_replace.items():
            column = str(raw_column).strip()
            if not q._is_sql_identifier(column) or (
                projection_columns != ("*",) and column not in projection_columns
            ):
                return None
            if not isinstance(pattern, str) or pattern == "":
                return None
            if replacement_map is not None:
                if raw_column not in replacement_map and column not in replacement_map:
                    return None
                replacement = replacement_map.get(raw_column, replacement_map.get(column))
            else:
                replacement = value
            if not isinstance(replacement, str):
                return None
            specs.append(
                {
                    "kind": "regex_replace_scalar",
                    "target_column": column,
                    "pattern": pattern,
                    "replacement": replacement,
                }
            )
        return tuple(specs)
    if (
        len(projection_columns) != 1
        or not isinstance(to_replace, str)
        or to_replace == ""
        or not isinstance(value, str)
    ):
        return None
    return (
        {
            "kind": "regex_replace_scalar",
            "target_column": projection_columns[0],
            "pattern": to_replace,
            "replacement": value,
        },
    )


def _normalize_fillna_target(
    value: object | None,
    *,
    axis: object | None,
    inplace: bool,
    method: object | None,
    limit: object | None,
    kwargs: Mapping[str, object],
) -> str:
    parts = [
        f"value={q._stable_target_value(value)}",
        f"axis={_workflow_columns.normalize_dropna_axis(axis)}",
        f"inplace={str(bool(inplace)).lower()}",
    ]
    if method is not None:
        parts.append(f"method={q._stable_target_value(method)}")
    if limit is not None:
        parts.append(f"limit={q._stable_target_value(limit)}")
    parts.extend(q._normalize_extra_kwargs("fillna", kwargs))
    return ";".join(parts)


def _normalize_fill_method(method: object | None) -> str | None:
    if method is None:
        return None
    normalized = q._require_non_empty("fillna method", method).lower().replace("-", "_")
    if normalized in {"ffill", "pad", "forward_fill", "forwardfill"}:
        return "ffill"
    if normalized in {"bfill", "backfill", "backward_fill", "backwardfill"}:
        return "bfill"
    raise ValueError("fillna method must be 'ffill'/'pad' or 'bfill'/'backfill'")


def _normalize_optional_positive_int(name: str, value: object | None) -> int | None:
    if value is None:
        return None
    return q._normalize_positive_int(name, value)


def _normalize_mask_target(
    *,
    cond: object,
    other: object | None,
    axis: object | None,
    inplace: bool,
    level: object | None,
    kwargs: Mapping[str, object],
) -> str:
    parts = [
        f"cond={q._require_non_empty('mask condition', cond)}",
        f"other={q._stable_target_value(other)}",
        f"axis={_workflow_columns.normalize_dropna_axis(axis)}",
        f"inplace={str(bool(inplace)).lower()}",
        f"level={q._stable_target_value(level)}",
    ]
    parts.extend(q._normalize_extra_kwargs("mask", kwargs))
    return ";".join(parts)


def _normalize_replace_target(
    *,
    to_replace: object | None,
    value: object | None,
    regex: bool,
    inplace: bool,
    method: object | None,
    limit: object | None,
    kwargs: Mapping[str, object],
) -> str:
    parts = [
        f"to_replace={q._stable_target_value(to_replace)}",
        f"value={q._stable_target_value(value)}",
        f"regex={str(bool(regex)).lower()}",
        f"inplace={str(bool(inplace)).lower()}",
        f"method={q._stable_target_value(method)}",
        f"limit={q._stable_target_value(limit)}",
    ]
    parts.extend(q._normalize_extra_kwargs("replace", kwargs))
    return ";".join(parts)


def _normalize_index_target(
    context: str,
    *,
    keys: object | None,
    drop: bool | None = None,
    kwargs: Mapping[str, object],
) -> str:
    parts = [f"keys={q._optional_columns_for_target(keys)}"]
    if drop is not None:
        parts.append(f"drop={str(bool(drop)).lower()}")
    parts.extend(q._normalize_extra_kwargs(context, kwargs))
    return ";".join(parts)


def _normalize_index_columns(keys: object) -> tuple[str, ...]:
    columns = q._normalize_columns((keys,))
    if any(not q._is_sql_identifier(column) for column in columns):
        raise ValueError("set_index keys admit only bare SQL identifiers")
    if len(set(columns)) != len(columns):
        raise ValueError("set_index keys must be unique")
    return columns


def _normalize_sort_index_target(
    *,
    ascending: bool,
    kwargs: Mapping[str, object],
) -> str:
    parts = [f"ascending={str(bool(ascending)).lower()}"]
    parts.extend(q._normalize_extra_kwargs("sort_index", kwargs))
    return ";".join(parts)


def _normalize_eval_target(
    expr: object,
    kwargs: Mapping[str, object],
) -> str:
    parts = [f"expr={q._require_non_empty('eval expression', expr)}"]
    parts.extend(q._normalize_extra_kwargs("eval", kwargs))
    return ";".join(parts)


def _eval_numeric_scalar_assignment_rewrites(
    expr: object,
    *,
    allow_zero_division: bool = False,
) -> tuple[dict[str, object], ...] | None:
    if not isinstance(expr, str):
        return None
    try:
        parsed = ast.parse(q._require_non_empty("eval expression", expr), mode="exec")
    except SyntaxError:
        return None
    if not parsed.body:
        return None
    rewrites: list[dict[str, object]] = []
    target_columns: set[str] = set()
    for statement in parsed.body:
        if not isinstance(statement, ast.Assign):
            return None
        if len(statement.targets) != 1 or not isinstance(statement.targets[0], ast.Name):
            return None
        target_column = q._normalize_output_column_name(statement.targets[0].id)
        if target_column in target_columns:
            return None
        target_columns.add(target_column)
        value = statement.value
        if not isinstance(value, ast.BinOp) or not isinstance(value.left, ast.Name):
            return None
        if q._normalize_output_column_name(value.left.id) != target_column:
            return None
        rewrite = _numeric_scalar_assignment_rewrite_from_binop(
            target_column, value, allow_zero_division=allow_zero_division
        )
        if rewrite is None:
            return None
        rewrites.append(rewrite)
    return tuple(rewrites) if rewrites else None


def _numeric_scalar_assignment_rewrite_from_binop(
    target_column: str,
    value: ast.BinOp,
    *,
    allow_zero_division: bool = False,
) -> dict[str, object] | None:
    operator = _eval_numeric_scalar_operator(value.op)
    if operator is None:
        return None
    operand = _eval_numeric_scalar_literal(value.right)
    if operand is None:
        return None
    if operator == "/" and float(operand) == 0.0 and not allow_zero_division:
        return None
    return {
        "kind": "numeric_scalar_arithmetic",
        "target_column": target_column,
        "operator": operator,
        "operand": operand,
    }


def _eval_numeric_scalar_operator(operator: ast.operator) -> str | None:
    if isinstance(operator, ast.Add):
        return "+"
    if isinstance(operator, ast.Sub):
        return "-"
    if isinstance(operator, ast.Mult):
        return "*"
    if isinstance(operator, ast.Div):
        return "/"
    return None


def _eval_numeric_scalar_literal(node: ast.AST) -> int | float | None:
    if isinstance(node, ast.Constant) and not isinstance(node.value, bool):
        if isinstance(node.value, (int, float)) and math.isfinite(float(node.value)):
            return node.value
        return None
    if (
        isinstance(node, ast.UnaryOp)
        and isinstance(node.op, ast.USub)
        and isinstance(node.operand, ast.Constant)
        and not isinstance(node.operand.value, bool)
        and isinstance(node.operand.value, (int, float))
    ):
        value = -node.operand.value
        return value if math.isfinite(float(value)) else None
    return None


def _vortex_expression_scalar_payload(
    value: object,
    *,
    target_dtype: str | None,
    allow_null: bool = True,
) -> dict[str, object] | None:
    if target_dtype is None:
        # Literal typing is independent of input schema; native binding and
        # checked coercion remain authoritative for the produced column.
        if value is None:
            return {"type": "null", "value": None} if allow_null else None
        if isinstance(value, bool):
            return {"type": "boolean", "value": value}
        if isinstance(value, int) and -(1 << 63) <= value < (1 << 64):
            return {"type": "int64" if value < (1 << 63) else "uint64", "value": value}
        if isinstance(value, float) and math.isfinite(value):
            return {"type": "float64", "value": value}
        if isinstance(value, str):
            return {"type": "utf8", "value": value}
        return q._vortex_exact_scalar_payload(value)
    temporal = parse_temporal_declaration(target_dtype)
    dtype = temporal or target_dtype.strip().lower().replace("-", "_")
    decimal_dtype = q._normalize_decimal_cast_dtype(dtype)
    supported_dtype = dtype in {
        "bool",
        "boolean",
        "int64",
        "int",
        "integer",
        "uint64",
        "uint",
        "unsigned",
        "float64",
        "float",
        "double",
        "utf8",
        "string",
        "str",
        "binary",
        "date32",
        "timestamp_micros",
    } or decimal_dtype is not None or temporal is not None
    if value is None:
        if not allow_null:
            return None
        return {"type": "null", "value": None} if supported_dtype else None
    if decimal_dtype is not None:
        if isinstance(value, Decimal):
            return q._vortex_exact_scalar_payload(value)
        if isinstance(value, int) and not isinstance(value, bool) and -(1 << 63) <= value < (1 << 64):
            return {"type": "int64" if value < (1 << 63) else "uint64", "value": value}
        return None
    if temporal is not None:
        if temporal in {"date32", "timestamp_micros"}:
            literal = q._vortex_exact_scalar_payload(value)
            return literal if literal is not None and literal["type"] == temporal else None
        from ._input_schema import temporal_input_value
        try:
            return {"type": temporal, "value": str(temporal_input_value(temporal, value))}
        except (ValueError, TypeError):
            return None
    if dtype in {"binary", "date32", "timestamp_micros"}:
        literal = q._vortex_exact_scalar_payload(value)
        return literal if literal is not None and literal["type"] == dtype else None
    if dtype in {"bool", "boolean"}:
        if isinstance(value, bool):
            return {"type": "boolean", "value": value}
        return None
    if dtype in {"int64", "int", "integer"}:
        if isinstance(value, bool) or not isinstance(value, int):
            return None
        return {"type": "int64", "value": value}
    if dtype in {"uint64", "uint", "unsigned"}:
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            return None
        return {"type": "uint64", "value": value}
    if dtype in {"float64", "float", "double"}:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return None
        parsed = float(value)
        if not math.isfinite(parsed):
            return None
        return {"type": "float64", "value": parsed}
    if dtype in {"utf8", "string", "str"}:
        if isinstance(value, str):
            return {"type": "utf8", "value": value}
        return None
    return None
