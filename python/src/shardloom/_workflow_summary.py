# SPDX-License-Identifier: Apache-2.0
"""Declare summaries and ordered limits over an existing lazy frame."""

from __future__ import annotations

from typing import Mapping, Sequence

from . import query as q


def describe(
    source_frame: q.LazyFrame, /,
    *columns: object,
    check: bool = False,
    **kwargs: object,
) -> (
    q.WorkflowProfileReport | q.UnsupportedWorkflowOperationReport
):
    target_ref = _normalize_describe_target(columns, kwargs)
    if not kwargs:
        if not columns:
            return source_frame.profile(check=check)
        normalized_columns = q._normalize_columns(columns)
        if source_frame.source.source_format == "vortex":
            projection_columns = source_frame._declared_projection_columns()
            if projection_columns is None:
                return source_frame._unsupported_operation("describe", target_ref, check=check)
            missing = tuple(
                column for column in normalized_columns if column not in projection_columns
            )
            if missing:
                return source_frame._unsupported_operation("describe", target_ref, check=check)
        if all(q._is_sql_identifier(column) for column in normalized_columns):
            return source_frame.select(*normalized_columns).profile(check=check)
    return source_frame._unsupported_operation("describe", target_ref, check=check)


def nunique(
    source_frame: q.LazyFrame, /,
    *columns: object,
    dropna: bool = True,
    check: bool = False,
    **kwargs: object,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    target_ref = _normalize_distinct_count_target(
        columns,
        dropna=dropna,
        kwargs=kwargs,
    )
    normalized_columns = q._normalize_columns(columns)
    if (
        not kwargs
        and dropna is True
        and len(normalized_columns) == 1
        and q._is_sql_identifier(normalized_columns[0])
        and source_frame._can_pass_relation()
    ):
        return source_frame.agg(unique_count=q.count_distinct(normalized_columns[0]))
    return source_frame._unsupported_operation("nunique", target_ref, check=check)


def value_counts(
    source_frame: q.LazyFrame, /,
    *columns: object,
    sort: bool = True,
    dropna: bool = True,
    check: bool = False,
    **kwargs: object,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    target_ref = _normalize_value_counts_target(
        columns,
        sort=sort,
        dropna=dropna,
        kwargs=kwargs,
    )
    normalized_columns = q._normalize_columns(columns)
    if (not kwargs and normalized_columns and all(q._is_sql_identifier(c) for c in normalized_columns)
            and source_frame._can_pass_relation()):
        frame = source_frame
        if dropna:
            frame = source_frame._with_filter_condition(
                " AND ".join(
                    f"{column} IS NOT NULL" for column in normalized_columns
                )
            )
        grouped = frame.group_by(*normalized_columns).count(alias="rows")
        if isinstance(grouped, q.LazyFrame):
            return grouped.sort("rows", descending=True) if sort else grouped
    return source_frame._unsupported_operation("value-counts", target_ref, check=check)


def nlargest(
    source_frame: q.LazyFrame, /,
    n: int,
    columns: object,
    *,
    keep: str = "first",
    check: bool = False,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    return _top_n_by_columns(
        source_frame, "nlargest",
        n,
        columns,
        descending=True,
        keep=keep,
        check=check,
    )


def nsmallest(
    source_frame: q.LazyFrame, /,
    n: int,
    columns: object,
    *,
    keep: str = "first",
    check: bool = False,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    return _top_n_by_columns(
        source_frame, "nsmallest",
        n,
        columns,
        descending=False,
        keep=keep,
        check=check,
    )


def _top_n_by_columns(
    source_frame: q.LazyFrame, /,
    operation: str,
    n: int,
    columns: object,
    *,
    descending: bool,
    keep: str,
    check: bool,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    normalized_n = _normalize_top_n_count(operation, n)
    normalized_columns = q._normalize_columns((columns,))
    normalized_keep = _normalize_top_n_keep(operation, keep)
    target_ref = _normalize_top_n_target(
        n=normalized_n,
        columns=normalized_columns,
        keep=normalized_keep,
    )
    if normalized_keep in {"first", "last", "all"} and source_frame._can_append_sort(
        normalized_columns
    ):
        sort_values = (
            ("desc" if descending else "asc", *normalized_columns)
            if normalized_keep == "first"
            else (
                "desc" if descending else "asc",
                f"keep={normalized_keep}",
                *normalized_columns,
            )
        )
        sorted_frame = source_frame._append(
            q.WorkflowOperation(
                "sort",
                sort_values,
            )
        )
        return sorted_frame.limit(normalized_n)
    if source_frame.source.source_format == "vortex":
        sort_values = (
            ("desc" if descending else "asc", *normalized_columns)
            if normalized_keep == "first"
            else (
                "desc" if descending else "asc",
                f"keep={normalized_keep}",
                *normalized_columns,
            )
        )
        sorted_frame = source_frame._append(
            q.WorkflowOperation(
                "sort",
                sort_values,
            )
        )
        return sorted_frame.limit(normalized_n)
    return source_frame._unsupported_operation(operation, target_ref, check=check)


def _normalize_describe_target(
    columns: Sequence[object],
    kwargs: Mapping[str, object],
) -> str:
    parts = [f"columns={q._optional_columns_for_target(columns or None)}"]
    parts.extend(q._normalize_extra_kwargs("describe", kwargs))
    return ";".join(parts)


def _normalize_distinct_count_target(
    columns: Sequence[object],
    *,
    dropna: bool,
    kwargs: Mapping[str, object],
) -> str:
    parts = [
        f"columns={q._optional_columns_for_target(columns or None)}",
        f"dropna={str(bool(dropna)).lower()}",
    ]
    parts.extend(q._normalize_extra_kwargs("nunique", kwargs))
    return ";".join(parts)


def _normalize_value_counts_target(
    columns: Sequence[object],
    *,
    sort: bool,
    dropna: bool,
    kwargs: Mapping[str, object],
) -> str:
    parts = [
        f"columns={q._optional_columns_for_target(columns or None)}",
        f"sort={str(bool(sort)).lower()}",
        f"dropna={str(bool(dropna)).lower()}",
    ]
    parts.extend(q._normalize_extra_kwargs("value_counts", kwargs))
    return ";".join(parts)


def _normalize_top_n_count(operation: str, value: object) -> int:
    q._validate_positive_row_count(f"{operation} n", value)
    return int(value)


def _normalize_top_n_keep(operation: str, value: str) -> str:
    normalized = q._require_non_empty(f"{operation} keep", value).lower().replace("_", "-")
    if normalized not in {"first", "last", "all"}:
        raise ValueError(f"{operation} keep must be 'first', 'last', or 'all'")
    return normalized


def _normalize_top_n_target(
    *,
    n: int,
    columns: tuple[str, ...],
    keep: str,
) -> str:
    return f"n={n};columns={','.join(columns)};keep={keep}"
