# SPDX-License-Identifier: Apache-2.0
"""Column edits and duplicate keys on an existing lazy frame."""

from __future__ import annotations

from typing import Mapping, Sequence

from . import query as q
from . import _workflow_columns


def rename(
    source_frame: q.LazyFrame, /,
    columns: Mapping[str, object] | Sequence[tuple[object, object]] | None = None,
    *,
    check: bool = False,
    **named_columns: object,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    items = _normalize_rename_items("rename", columns, named_columns)
    if all(q._is_sql_identifier(source) for source, _ in items) and source_frame._can_pass_relation():
        projection = _workflow_columns.rename(source_frame, items)
        edits = ",".join(f"{source} AS {target}" for source, target in items)
        return source_frame._with_rewritten_projection(projection, wildcard=f"* RENAME ({edits})")
    target_ref = ",".join(f"{source}={target}" for source, target in items)
    return source_frame._unsupported_operation("rename", target_ref, check=check)


def drop(
    source_frame: q.LazyFrame, /,
    *labels: object,
    columns: object | None = None,
    check: bool = False,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    target_columns = _normalize_drop_columns(labels, columns)
    if all(q._is_sql_identifier(name) for name in target_columns) and source_frame._can_pass_relation():
        projection = _workflow_columns.drop(source_frame, target_columns)
        return source_frame._with_rewritten_projection(
            projection, wildcard=f"* EXCLUDE ({','.join(target_columns)})",
        )
    target_ref = ",".join(target_columns)
    return source_frame._unsupported_operation("drop", target_ref, check=check)


def dropna(
    source_frame: q.LazyFrame, /,
    *,
    subset: object | None = None,
    how: str = "any",
    axis: object | None = None,
    thresh: int | None = None,
    check: bool = False,
    **kwargs: object,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    target_ref = _normalize_dropna_target(
        subset=subset,
        how=how,
        axis=axis,
        thresh=thresh,
        kwargs=kwargs,
    )
    predicate = _workflow_columns.dropna_predicate(
        source_frame, subset,
        how=how,
        axis=axis,
        thresh=thresh,
        kwargs=kwargs,
    )
    if predicate is not None:
        if predicate == "":
            return source_frame
        return source_frame._with_filter_condition(predicate)
    return source_frame._unsupported_operation("dropna", target_ref, check=check)


def astype(
    source_frame: q.LazyFrame, /,
    dtype: object,
    *,
    errors: str = "raise",
    check: bool = False,
    **kwargs: object,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    target_ref = _normalize_astype_target(dtype=dtype, errors=errors, kwargs=kwargs)
    if not kwargs and _normalize_astype_errors(errors) == "raise":
        result = _workflow_columns.replace(source_frame, "astype", dtype)
        if result is not None:
            return result
    return source_frame._unsupported_operation("astype", target_ref, check=check)


def duplicated(
    source_frame: q.LazyFrame, /,
    subset: object | None = None,
    *,
    keep: str | bool = "first",
    check: bool = False,
    **kwargs: object,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    target_ref = _normalize_duplicated_target(subset=subset, keep=keep, kwargs=kwargs)
    normalized_keep = _normalize_duplicate_keep_value(keep)
    if not kwargs and normalized_keep in {"first", "last", "false"}:
        columns = _duplicate_keys(source_frame, subset)
        if columns is not None:
            return source_frame._append(
                q.WorkflowOperation("duplicate_mask", (*columns, f"keep={normalized_keep}"))
            )
    return source_frame._unsupported_operation("duplicated", target_ref, check=check)


def isna(
    source_frame: q.LazyFrame, /,
    *columns: object,
    check: bool = False,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    target_ref = _normalize_null_mask_target(columns)
    if projection := _workflow_columns.null_mask(source_frame, columns, is_not=False):
        return source_frame._with_rewritten_projection(projection)
    return source_frame._unsupported_operation("isna", target_ref, check=check)


def notna(
    source_frame: q.LazyFrame, /,
    *columns: object,
    check: bool = False,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    target_ref = _normalize_null_mask_target(columns)
    if projection := _workflow_columns.null_mask(source_frame, columns, is_not=True):
        return source_frame._with_rewritten_projection(projection)
    return source_frame._unsupported_operation("notna", target_ref, check=check)


def drop_duplicates(
    source_frame: q.LazyFrame, /,
    subset: object | None = None,
    *,
    keep: str | bool = "first",
    check: bool = False,
    **kwargs: object,
) -> "q.LazyFrame | q.UnsupportedWorkflowOperationReport":
    if not kwargs:
        normalized_keep = _normalize_duplicate_keep_value(keep)
        try:
            keys = _duplicate_keys(source_frame, subset)
        except (TypeError, ValueError):
            keys = None
        if keys and normalized_keep in {"first", "last", "false"}:
            return source_frame._append(
                q.WorkflowOperation("drop_duplicates", (*keys, f"keep={normalized_keep}"))
            )
    target_ref = _normalize_duplicated_target(
        subset=subset,
        keep=keep,
        kwargs=kwargs,
    )
    return source_frame._unsupported_operation("drop-duplicates", target_ref, check=check)


def _duplicate_keys(
    source_frame: q.LazyFrame, /,
    subset: object | None,
) -> tuple[str, ...] | None:
    projection_columns = source_frame._unary_projection_columns()
    if projection_columns is None:
        return None
    if subset is None:
        return ("*",)
    subset_columns = q._normalize_columns((subset,))
    if not subset_columns or any(not q._is_sql_identifier(column) for column in subset_columns):
        return None
    missing = tuple(column for column in subset_columns if column not in projection_columns) if projection_columns != ("*",) else ()
    if missing:
        raise ValueError(
            "duplicated subset referenced unknown declared/projection column(s): "
            + ", ".join(missing)
        )
    return subset_columns


def _normalize_rename_items(
    context: str,
    columns: Mapping[str, object] | Sequence[tuple[object, object]] | None,
    named_columns: Mapping[str, object],
) -> tuple[tuple[str, str], ...]:
    """Normalize ordered source/target column pairs for rename diagnostics."""

    raw_items: list[tuple[object, object]] = []
    if columns is not None:
        if isinstance(columns, Mapping):
            raw_items.extend(columns.items())
        elif q._is_non_string_sequence(columns):
            for item in columns:
                if not q._is_non_string_sequence(item) or len(item) != 2:
                    raise ValueError(f"{context} sequence entries must be (source, target) pairs")
                source, target = item
                raw_items.append((source, target))
        else:
            raise TypeError(
                f"{context} columns must be a mapping or sequence of (source, target) pairs"
            )
    raw_items.extend(named_columns.items())
    if not raw_items:
        raise ValueError(f"{context} columns must not be empty")

    normalized: list[tuple[str, str]] = []
    seen_sources: set[str] = set()
    seen_targets: set[str] = set()
    for source, target in raw_items:
        source_name = q._require_non_empty("source column name", source)
        target_name = q._normalize_output_column_name(target)
        if source_name in seen_sources:
            raise ValueError(f"{context} source column names must be unique")
        if target_name in seen_targets:
            raise ValueError(f"{context} target column names must be unique")
        seen_sources.add(source_name)
        seen_targets.add(target_name)
        normalized.append((source_name, target_name))
    return tuple(normalized)


def _normalize_drop_columns(
    labels: Sequence[object],
    columns: object | None,
) -> tuple[str, ...]:
    raw_columns: list[object] = []
    if len(labels) == 1 and q._is_non_string_sequence(labels[0]):
        raw_columns.extend(labels[0])
    else:
        raw_columns.extend(labels)
    if columns is not None:
        if q._is_non_string_sequence(columns):
            raw_columns.extend(columns)
        else:
            raw_columns.append(columns)
    values = [q._require_non_empty("drop column", column) for column in raw_columns]
    if not values:
        raise ValueError("drop columns must not be empty")
    duplicates = [column for column in dict.fromkeys(values) if values.count(column) > 1]
    if duplicates:
        raise ValueError("drop columns must be unique")
    return tuple(values)


def _normalize_null_mask_target(columns: Sequence[object]) -> str:
    return f"columns={q._optional_columns_for_target(columns or None)}"


def _normalize_dropna_target(
    *,
    subset: object | None,
    how: str,
    axis: object | None,
    thresh: int | None,
    kwargs: Mapping[str, object],
) -> str:
    parts = [
        f"subset={q._optional_columns_for_target(subset)}",
        f"how={_workflow_columns.normalize_dropna_how(how)}",
        f"axis={_workflow_columns.normalize_dropna_axis(axis)}",
    ]
    if thresh is not None:
        parts.append(f"thresh={q._normalize_non_negative_int('dropna thresh', thresh)}")
    parts.extend(q._normalize_extra_kwargs("dropna", kwargs))
    return ";".join(parts)


def _normalize_astype_errors(value: str) -> str:
    normalized = q._require_non_empty("astype errors", value).lower().replace("_", "-")
    if normalized not in {"raise", "ignore"}:
        raise ValueError("astype errors must be 'raise' or 'ignore'")
    return normalized


def _normalize_astype_target(
    *,
    dtype: object,
    errors: str,
    kwargs: Mapping[str, object],
) -> str:
    if isinstance(dtype, Mapping):
        dtype_ref = "{" + ",".join(
            f"{q._require_non_empty('astype column', column)}={q._normalize_cast_dtype(raw_dtype)}"
            for column, raw_dtype in sorted(dtype.items(), key=lambda item: str(item[0]))
        ) + "}"
    else:
        dtype_ref = q._normalize_cast_dtype(dtype)
    parts = [f"dtype={dtype_ref}", f"errors={_normalize_astype_errors(errors)}"]
    parts.extend(q._normalize_extra_kwargs("astype", kwargs))
    return ";".join(parts)


def _normalize_duplicated_target(
    *,
    subset: object | None,
    keep: str | bool,
    kwargs: Mapping[str, object],
) -> str:
    normalized_keep = _normalize_duplicate_keep_value(keep)
    parts = [
        f"subset={q._optional_columns_for_target(subset)}",
        f"keep={normalized_keep}",
    ]
    parts.extend(q._normalize_extra_kwargs("duplicated", kwargs))
    return ";".join(parts)


def _normalize_duplicate_keep_value(keep: str | bool) -> str:
    if keep is False:
        return "false"
    normalized_keep = q._require_non_empty("duplicate keep", keep).lower().replace("_", "-")
    if normalized_keep not in {"first", "last"}:
        raise ValueError("duplicate keep must be 'first', 'last', or False")
    return normalized_keep
