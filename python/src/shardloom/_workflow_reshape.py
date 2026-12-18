# SPDX-License-Identifier: Apache-2.0
"""Assemble reshape declarations without evaluating or reading the input."""

from __future__ import annotations

import json
import math
import os
from typing import Mapping, Sequence

from . import query as q


def _vortex_explode_projection_payload(columns: Sequence[str]) -> str | None:
    if not columns:
        return None
    if len(columns) == 1:
        dotted = _split_dotted_field_accessor(columns[0])
        if dotted is not None:
            source_column, element_field = dotted
            return json.dumps(
                {
                    "column": source_column,
                    "element_field": element_field,
                    "output_column": element_field,
                },
                separators=(",", ":"),
                sort_keys=True,
            )
    if any(not q._is_sql_identifier(column) for column in columns):
        return None
    payload: dict[str, object]
    if len(columns) == 1:
        payload = {"column": columns[0]}
    else:
        payload = {"explode_columns": list(columns)}
    return json.dumps(payload, separators=(",", ":"), sort_keys=True)


def _split_dotted_field_accessor(value: str) -> tuple[str, str] | None:
    parts = value.split(".")
    if len(parts) != 2:
        return None
    source_column, field = (part.strip() for part in parts)
    if not q._is_sql_identifier(source_column) or not q._is_sql_identifier(field):
        return None
    return source_column, field


def _vortex_pivot_projection_payload(
    *,
    index: object | None,
    columns: object | None,
    values: object | None,
    aggregate: str,
    kwargs: Mapping[str, object],
) -> str | None:
    if index is None or columns is None or values is None:
        return None
    try:
        index_columns = q._normalize_columns((index,))
        pivot_columns = q._normalize_columns((columns,))
        value_columns = q._normalize_columns((values,))
    except (TypeError, ValueError):
        return None
    if len(index_columns) != 1 or len(pivot_columns) != 1 or len(value_columns) != 1:
        return None
    index_column = index_columns[0]
    pivot_column = pivot_columns[0]
    value_column = value_columns[0]
    if (
        not q._is_sql_identifier(index_column)
        or not q._is_sql_identifier(pivot_column)
        or not q._is_sql_identifier(value_column)
        or len({index_column, pivot_column, value_column}) != 3
    ):
        return None
    normalized_aggregate = aggregate.strip().lower().replace("-", "_")
    policy_kwargs = _normalize_pivot_policy_kwargs(kwargs)
    if policy_kwargs is None:
        return None
    aliases = {
        "first": "first_unique",
        "first_unique": "first_unique",
        "unique": "first_unique",
        "sum": "sum",
        "count": "count",
        "mean": "mean",
        "avg": "mean",
        "min": "min",
        "max": "max",
    }
    aggregate_value = aliases.get(normalized_aggregate)
    if aggregate_value is None:
        return None
    if aggregate_value == "first_unique" and bool(policy_kwargs.get("margins", False)):
        return None
    payload = {
        "aggregate": aggregate_value,
        "index_column": index_column,
        "pivot_column": pivot_column,
        "value_column": value_column,
    }
    payload.update(policy_kwargs)
    return json.dumps(payload, separators=(",", ":"), sort_keys=True)


def _normalize_pivot_policy_kwargs(kwargs: Mapping[str, object]) -> dict[str, object] | None:
    allowed = {"fill_value", "dropna", "margins", "margins_name"}
    if any(key not in allowed for key in kwargs):
        return None
    policy: dict[str, object] = {}
    if "fill_value" in kwargs:
        fill_value = _json_scalar_policy_value(kwargs["fill_value"])
        if fill_value is None and kwargs["fill_value"] is not None:
            return None
        policy["fill_value"] = fill_value
    if "dropna" in kwargs:
        dropna = kwargs["dropna"]
        if not isinstance(dropna, bool):
            return None
        policy["dropna"] = dropna
    if "margins" in kwargs:
        margins = kwargs["margins"]
        if not isinstance(margins, bool):
            return None
        policy["margins"] = margins
    if "margins_name" in kwargs:
        margins_name = q._require_non_empty("pivot_table margins_name", kwargs["margins_name"])
        policy["margins_name"] = margins_name
    return policy


def _json_scalar_policy_value(value: object) -> object | None:
    if value is None:
        return None
    if isinstance(value, bool | int | str):
        return value
    if isinstance(value, float) and math.isfinite(value):
        return value
    return q._vortex_exact_scalar_payload(value)


def _normalize_pivot_table_single_aggregate(
    aggfunc: object | None,
    *,
    values: object | None,
) -> str | None:
    if aggfunc is None:
        return "mean"
    if isinstance(aggfunc, str):
        return q._require_non_empty("pivot_table aggfunc", aggfunc)
    if isinstance(aggfunc, Mapping):
        if len(aggfunc) != 1 or values is None:
            return None
        try:
            value_columns = q._normalize_columns((values,))
        except (TypeError, ValueError):
            return None
        if len(value_columns) != 1:
            return None
        raw_key, raw_value = next(iter(aggfunc.items()))
        if str(raw_key).strip() != value_columns[0]:
            return None
        return _normalize_pivot_table_single_aggregate(raw_value, values=values)
    if q._is_non_string_sequence(aggfunc):
        if len(aggfunc) != 1:
            return None
        return _normalize_pivot_table_single_aggregate(aggfunc[0], values=values)
    return None


def _vortex_melt_projection_payload(
    *,
    id_vars: object | None,
    value_vars: object | None,
    var_name: object | None,
    value_name: object | None,
    kwargs: Mapping[str, object],
) -> str | None:
    if kwargs:
        return None
    try:
        id_columns = q._normalize_optional_columns(id_vars)
        value_columns = None if value_vars is None else q._normalize_columns((value_vars,))
    except (TypeError, ValueError):
        return None
    variable_column = "variable" if var_name is None else str(var_name).strip()
    value_column = "value" if value_name is None else str(value_name).strip()
    if (
        value_columns == ()
        or not variable_column
        or not value_column
        or variable_column == value_column
        or any(not q._is_sql_identifier(column) for column in id_columns)
        or any(not q._is_sql_identifier(column) for column in value_columns or ())
        or not q._is_sql_identifier(variable_column)
        or not q._is_sql_identifier(value_column)
        or variable_column in id_columns
        or value_column in id_columns
    ):
        return None
    payload = {
        "id_columns": list(id_columns),
        "value_columns": "*" if value_columns is None else list(value_columns),
        "variable_column": variable_column,
        "value_column": value_column,
    }
    return json.dumps(payload, separators=(",", ":"), sort_keys=True)


def _vortex_rolling_window_payload(
    column: object,
    *,
    output_column: object | None,
    window_size: int,
    min_periods: int,
    aggregate: str,
    center: bool = False,
) -> str | None:
    source_column = q._normalize_expression_column(column)
    if "." in source_column:
        return None
    output = (
        q._normalize_output_column_name(output_column)
        if output_column is not None
        else q._normalize_output_column_name(f"{source_column}_rolling_{aggregate}")
    )
    if output == source_column:
        return None
    normalized_window = q._normalize_positive_int("rolling window", window_size)
    normalized_min_periods = q._normalize_positive_int("rolling min_periods", min_periods)
    normalized_aggregate = aggregate.strip().lower()
    if normalized_min_periods > normalized_window or normalized_aggregate not in {
        "sum",
        "mean",
        "count",
        "min",
        "max",
    }:
        return None
    return json.dumps(
        {
            "aggregate": normalized_aggregate,
            "min_periods": normalized_min_periods,
            "output_column": output,
            "source_column": source_column,
            "window_size": normalized_window,
            "center": bool(center),
        },
        separators=(",", ":"),
        sort_keys=True,
    )


def explode(
    source_frame: q.LazyFrame, /,
    *columns: object,
    ignore_index: bool = False,
    check: bool = False,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    normalized_columns = q._normalize_columns(columns)
    target_ref = ",".join(normalized_columns)
    if ignore_index:
        target_ref = f"{target_ref};ignore_index=true"
    payload = _vortex_explode_projection_payload(normalized_columns)
    if payload is not None:
        return source_frame._append(q.WorkflowOperation("explode", (payload,)))
    return source_frame._unsupported_operation("explode", target_ref, check=check)


def merge(
    source_frame: q.LazyFrame, /,
    other: "q.LazyFrame | str",
    *,
    on: object | None = None,
    left_on: object | None = None,
    right_on: object | None = None,
    how: str = "inner",
    check: bool = False,
    **kwargs: object,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    if not kwargs and on is not None and left_on is None and right_on is None:
        normalized_how = q._normalize_join_how(how)
        try:
            columns = q._join_key_names(on)
        except (TypeError, ValueError):
            columns = ""
        if columns:
            joined = source_frame._joined_frame(other, columns, normalized_how)
            if joined is not None:
                return joined
    target_ref = _normalize_merge_target(
        other, on=on, left_on=left_on, right_on=right_on, how=how, kwargs=kwargs,
    )
    return source_frame._unsupported_operation("merge", target_ref, check=check)


def concat(
    source_frame: q.LazyFrame, /,
    others: "q.LazyFrame | str | Sequence[q.LazyFrame | str]",
    *,
    axis: int = 0,
    join: str = "outer",
    check: bool = False,
    **kwargs: object,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    target_ref = _normalize_concat_target(others, axis=axis, join=join, kwargs=kwargs)
    other = _single_lazyframe_target(others)
    projection = source_frame._explicit_set_operation_projection_columns()
    other_projection = (
        other._explicit_set_operation_projection_columns() if other is not None else None
    )
    if (
        axis == 0
        and not kwargs
        and other is not None
        and projection == other_projection
        and projection is not None
    ):
        return source_frame.union_all(other, check=check)
    return source_frame._unsupported_operation("concat", target_ref, check=check)


def pivot(
    source_frame: q.LazyFrame, /,
    *,
    index: object | None = None,
    columns: object | None = None,
    values: object | None = None,
    check: bool = False,
    **kwargs: object,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    target_ref = _normalize_pivot_target(
        index=index,
        columns=columns,
        values=values,
        kwargs=kwargs,
    )
    payload = _vortex_pivot_projection_payload(
        index=index,
        columns=columns,
        values=values,
        aggregate="first_unique",
        kwargs=kwargs,
    )
    if payload is not None:
        return source_frame._append(q.WorkflowOperation("pivot", (payload,)))
    return source_frame._unsupported_operation("pivot", target_ref, check=check)


def pivot_table(
    source_frame: q.LazyFrame, /,
    *,
    values: object | None = None,
    index: object | None = None,
    columns: object | None = None,
    aggfunc: object | None = None,
    check: bool = False,
    **kwargs: object,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    target_ref = _normalize_pivot_table_target(
        values=values,
        index=index,
        columns=columns,
        aggfunc=aggfunc,
        kwargs=kwargs,
    )
    aggregate = _normalize_pivot_table_single_aggregate(
        aggfunc,
        values=values,
    )
    payload = _vortex_pivot_projection_payload(
        index=index,
        columns=columns,
        values=values,
        aggregate=aggregate or "",
        kwargs=kwargs,
    )
    if payload is not None:
        return source_frame._append(q.WorkflowOperation("pivot", (payload,)))
    return source_frame._unsupported_operation("pivot-table", target_ref, check=check)


def melt(
    source_frame: q.LazyFrame, /,
    *,
    id_vars: object | None = None,
    value_vars: object | None = None,
    var_name: object | None = None,
    value_name: object | None = None,
    ignore_index: bool = True,
    check: bool = False,
    **kwargs: object,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    target_ref = _normalize_melt_target(
        id_vars=id_vars,
        value_vars=value_vars,
        var_name=var_name,
        value_name=value_name,
        ignore_index=ignore_index,
        kwargs=kwargs,
    )
    if not kwargs and source_frame._can_pass_relation():
        base = source_frame
        if value_vars is None:
            value_vars = _schema_declared_melt_value_columns(source_frame, id_vars)
        if not ignore_index:
            from ._workflow_rewrites import _with_row_number
            indexed = _with_row_number(source_frame)
            if indexed is None:
                return source_frame._unsupported_operation("melt", target_ref, check=check)
            base, index = indexed
            id_vars = (index, *q._normalize_optional_columns(id_vars))
        payload = _vortex_melt_projection_payload(
            id_vars=id_vars, value_vars=value_vars, var_name=var_name,
            value_name=value_name, kwargs=kwargs,
        )
        if payload is not None:
            return base._append(q.WorkflowOperation("melt", (payload,)))
    return source_frame._unsupported_operation("melt", target_ref, check=check)


def rolling(
    source_frame: q.LazyFrame, /,
    window: object,
    *,
    min_periods: int | None = None,
    center: bool = False,
    check: bool = False,
    **kwargs: object,
) -> "q.RollingFrame | q.UnsupportedWorkflowOperationReport":
    target_ref = _normalize_rolling_target(
        window,
        min_periods=min_periods,
        center=center,
        kwargs=kwargs,
    )
    if kwargs:
        return source_frame._unsupported_operation("rolling", target_ref, check=check)
    try:
        window_size = q._normalize_positive_int("rolling window", window)
        min_window_periods = (
            window_size
            if min_periods is None
            else q._normalize_positive_int("rolling min_periods", min_periods)
        )
    except (TypeError, ValueError):
        return source_frame._unsupported_operation("rolling", target_ref, check=check)
    if min_window_periods > window_size:
        return source_frame._unsupported_operation("rolling", target_ref, check=check)
    return q.RollingFrame(
        frame=source_frame,
        window=window_size,
        min_periods=min_window_periods,
        center=bool(center),
    )


def _schema_declared_melt_value_columns(
    source_frame: q.LazyFrame, /,
    id_vars: object | None,
) -> tuple[str, ...] | None:
    projection_columns = source_frame._unary_projection_columns()
    if projection_columns is None or projection_columns == ("*",):
        return None
    try:
        id_columns = q._normalize_optional_columns(id_vars)
    except (TypeError, ValueError):
        return None
    if any(not q._is_sql_identifier(column) for column in id_columns):
        return None
    missing = tuple(column for column in id_columns if column not in projection_columns)
    if missing:
        raise ValueError(
            "melt id_vars referenced unknown declared/projection column(s): "
            + ", ".join(missing)
        )
    ids = set(id_columns)
    return tuple(name for name in projection_columns if name not in ids)


def _normalize_merge_target(
    other: "q.LazyFrame | str",
    *,
    on: object | None,
    left_on: object | None,
    right_on: object | None,
    how: str,
    kwargs: Mapping[str, object],
) -> str:
    normalized_how = q._normalize_join_how(how)
    if on is not None and (left_on is not None or right_on is not None):
        raise ValueError("merge accepts either on= or left_on=/right_on=, not both")
    parts = [f"how={normalized_how}"]
    if on is not None:
        parts.append(f"on={q._join_columns_for_target('merge on', on)}")
    elif left_on is not None or right_on is not None:
        if left_on is None or right_on is None:
            raise ValueError("merge requires both left_on and right_on when using sided keys")
        parts.append(f"left_on={q._join_columns_for_target('merge left_on', left_on)}")
        parts.append(f"right_on={q._join_columns_for_target('merge right_on', right_on)}")
    else:
        parts.append("on=implicit_common_columns")
    parts.extend(q._normalize_extra_kwargs("merge", kwargs))
    parts.append(q._workflow_target_summary(other))
    return ";".join(parts)


def _normalize_concat_target(
    others: "q.LazyFrame | str | Sequence[q.LazyFrame | str]",
    *,
    axis: int,
    join: str,
    kwargs: Mapping[str, object],
) -> str:
    if isinstance(axis, bool) or axis not in (0, 1):
        raise ValueError("concat axis must be 0 or 1")
    normalized_join = q._require_non_empty("concat join", join).lower()
    if normalized_join not in {"inner", "outer"}:
        raise ValueError("concat join must be inner or outer")
    targets = _normalize_workflow_targets(others)
    parts = [f"axis={axis}", f"join={normalized_join}"]
    parts.extend(q._normalize_extra_kwargs("concat", kwargs))
    parts.extend(targets)
    return ";".join(parts)


def _normalize_pivot_target(
    *,
    index: object | None,
    columns: object | None,
    values: object | None,
    kwargs: Mapping[str, object],
) -> str:
    parts = [
        f"index={q._optional_columns_for_target(index)}",
        f"columns={q._optional_columns_for_target(columns)}",
        f"values={q._optional_columns_for_target(values)}",
    ]
    parts.extend(q._normalize_extra_kwargs("pivot", kwargs))
    return ";".join(parts)


def _normalize_pivot_table_target(
    *,
    values: object | None,
    index: object | None,
    columns: object | None,
    aggfunc: object | None,
    kwargs: Mapping[str, object],
) -> str:
    parts = [
        f"index={q._optional_columns_for_target(index)}",
        f"columns={q._optional_columns_for_target(columns)}",
        f"values={q._optional_columns_for_target(values)}",
        f"aggfunc={q._require_non_empty('pivot_table aggfunc', aggfunc or 'mean')}",
    ]
    parts.extend(q._normalize_extra_kwargs("pivot_table", kwargs))
    return ";".join(parts)


def _normalize_melt_target(
    *,
    id_vars: object | None,
    value_vars: object | None,
    var_name: object | None,
    value_name: object | None,
    ignore_index: bool,
    kwargs: Mapping[str, object],
) -> str:
    parts = [
        f"id_vars={q._optional_columns_for_target(id_vars)}",
        f"value_vars={q._optional_columns_for_target(value_vars)}",
        f"ignore_index={str(bool(ignore_index)).lower()}",
    ]
    if var_name is not None:
        parts.append(f"var_name={q._require_non_empty('melt var_name', var_name)}")
    if value_name is not None:
        parts.append(f"value_name={q._require_non_empty('melt value_name', value_name)}")
    parts.extend(q._normalize_extra_kwargs("melt", kwargs))
    return ";".join(parts)


def _normalize_rolling_target(
    window: object,
    *,
    min_periods: int | None,
    center: bool,
    kwargs: Mapping[str, object],
) -> str:
    parts = [f"window={q._require_non_empty('rolling window', window)}"]
    if min_periods is not None:
        parts.append(
            f"min_periods={q._normalize_non_negative_int('rolling min_periods', min_periods)}"
        )
    parts.append(f"center={str(bool(center)).lower()}")
    parts.extend(q._normalize_extra_kwargs("rolling", kwargs))
    return ";".join(parts)


def _normalize_rolling_aggregate_target(
    aggregate: str,
    column: object,
    *,
    alias: object | None,
    kwargs: Mapping[str, object],
) -> str:
    parts = [
        f"aggregate={q._require_non_empty('rolling aggregate', aggregate)}",
        f"column={q._require_non_empty('rolling column', column)}",
    ]
    if alias is not None:
        parts.append(f"alias={q._require_non_empty('rolling alias', alias)}")
    parts.extend(q._normalize_extra_kwargs("rolling aggregate", kwargs))
    return ";".join(parts)


def _normalize_workflow_targets(
    value: "q.LazyFrame | str | Sequence[q.LazyFrame | str]",
) -> tuple[str, ...]:
    if isinstance(value, q.LazyFrame) or isinstance(value, (str, os.PathLike)):
        targets = (q._workflow_target_summary(value),)
    elif q._is_non_string_sequence(value):
        targets = tuple(q._workflow_target_summary(item) for item in value)
    else:
        raise TypeError("concat others must be a workflow, path, or sequence of workflows/paths")
    if not targets:
        raise ValueError("concat others must not be empty")
    return targets


def _single_lazyframe_target(
    value: "q.LazyFrame | str | Sequence[q.LazyFrame | str]",
) -> q.LazyFrame | None:
    if isinstance(value, q.LazyFrame):
        return value
    if q._is_non_string_sequence(value) and len(value) == 1 and isinstance(value[0], q.LazyFrame):
        return value[0]
    return None
