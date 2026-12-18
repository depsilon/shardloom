# SPDX-License-Identifier: Apache-2.0
"""Column edits over the immediate relation. Reader hints never close its schema."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Literal

from ._workflow_stages import visible_columns

if TYPE_CHECKING:
    from .query import LazyFrame

Names = tuple[str, ...]


def _known(frame: LazyFrame) -> Names | None:
    from .query import _is_sql_identifier

    names = visible_columns(frame)
    return names if names and all(_is_sql_identifier(name) for name in names) else None


def _validate(operation: str, requested: Names, known: Names | None) -> None:
    if known is not None:
        present = set(known)
        missing = tuple(name for name in requested if name not in present)
        if missing:
            raise ValueError(
                f"{operation} referenced unknown declared/projection column(s): "
                + ", ".join(missing)
            )


def rename(frame: LazyFrame, items: tuple[tuple[str, str], ...]) -> Names | None:
    names = _known(frame)
    if names is None:
        return None
    edits = dict(items)
    _validate("rename", tuple(edits), names)
    output = tuple(edits.get(name, name) for name in names)
    if len(set(output)) != len(output):
        raise ValueError("rename output column names must be unique")
    return tuple(name if name == target else f"{name} AS {target}"
                 for name, target in zip(names, output))


def drop(frame: LazyFrame, columns: Names) -> Names | None:
    names = _known(frame)
    if names is None:
        return None
    _validate("drop", columns, names)
    excluded = set(columns)
    kept = tuple(name for name in names if name not in excluded)
    if not kept:
        raise ValueError("drop must leave at least one projected column")
    return kept


def _replacement(operation: Literal["fillna", "astype"], name: str, value: object) -> str | None:
    from . import query as q

    if operation == "astype":
        return f"CAST({name} AS {q._normalize_cast_dtype(value)})"
    if value is None:
        return None
    try:
        literal = q._sql_literal(value)
    except (TypeError, ValueError):
        return None
    return f"COALESCE({name}, {literal})"


def replace(
    frame: LazyFrame, operation: Literal["fillna", "astype"], value: object,
) -> LazyFrame | None:
    """A mapping edits named inputs. A scalar transforms every visible column."""
    from . import query as q

    if not isinstance(value, Mapping):
        expression = _replacement(operation, "COLUMNS(*)", value)
        return frame._with_rewritten_projection((expression,)) if expression else None
    if not value:
        return None
    names = _known(frame)
    edits: dict[str, str] = {}
    for raw, operand in value.items():
        name = q._require_non_empty(f"{operation} column", raw)
        if not q._is_sql_identifier(name):
            raise ValueError(f"{operation} column names admit only bare SQL identifiers")
        expr = _replacement(operation, name, operand)
        if expr is None:
            return None
        edits[name] = f"{expr} AS {name}"
    _validate(operation, tuple(edits), names)
    projection = tuple(edits.get(name, name) for name in names) if names else None
    return frame._with_rewritten_projection(
        projection, wildcard=f"* REPLACE OR ADD ({','.join(edits.values())})",
    )


def _targets(frame: LazyFrame, operation: str, columns: tuple[object, ...]) -> Names | None:
    from . import query as q

    names = _known(frame)
    if not columns:
        return names
    targets = q._normalize_columns(columns)
    if not targets or not all(q._is_sql_identifier(name) for name in targets):
        return None
    _validate(operation, targets, names)
    return targets


def null_mask(frame: LazyFrame, columns: tuple[object, ...], *, is_not: bool) -> Names | None:
    targets = _targets(frame, "null-mask", columns)
    predicate = "IS NOT NULL" if is_not else "IS NULL"
    if not targets:
        return None if columns else (f"COLUMNS(*) {predicate}",)
    return tuple(f"{name} {predicate} AS {name}" for name in targets)


def normalize_dropna_how(value: str) -> str:
    from .query import _require_non_empty

    normalized = _require_non_empty("dropna how", value).lower().replace("_", "-")
    if normalized not in {"any", "all"}:
        raise ValueError("dropna how must be 'any' or 'all'")
    return normalized


def normalize_dropna_axis(value: object | None) -> str:
    if value is None:
        return "rows"
    if value in (0, "0", "index", "row", "rows"):
        return "rows"
    if value in (1, "1", "columns", "column", "cols"):
        return "columns"
    raise ValueError("dropna axis must be 0/'index' or 1/'columns'")


def dropna_predicate(
    frame: LazyFrame, subset: object | None, *, how: str, axis: object | None,
    thresh: int | None, kwargs: Mapping[str, object],
) -> str | None:
    from . import query as q

    if (kwargs or normalize_dropna_axis(axis) != "rows"
            or any(operation.kind == "limit" for operation in frame.operations)):
        return None
    how = normalize_dropna_how(how)
    targets = _targets(frame, "dropna", (subset,) if subset is not None else ())
    if subset is not None and not targets:
        return None
    if thresh is not None:
        threshold = q._normalize_non_negative_int("dropna thresh", thresh)
        # An explicit subset still owes name resolution at the schema boundary.
        # Rust folds the constant after binding every requested field.
        if threshold == 0 and subset is None:
            return ""
        fields = ",".join(targets) if targets else "*"
        return f"NUM_NONNULLS({fields}) >= {threshold}"
    if targets is None:
        return "NUM_NULLS(*) = 0" if how == "any" else "NUM_NONNULLS(*) >= 1"
    joiner = " AND " if how == "any" else " OR "
    return joiner.join(f"{name} IS NOT NULL" for name in targets)
