# SPDX-License-Identifier: Apache-2.0
"""Ordered declarations shared by native binding and portable SQL descriptions.

Only explicit output names are known here. Wildcards, join resolution, dynamic
pivot keys and type inference belong to the native binder. Never inspect a
source, invoke a producer or render a parent just to compose another operation.
"""

from __future__ import annotations

import json
import re
from typing import TYPE_CHECKING, NamedTuple

from ._workflow_io import input_columns

if TYPE_CHECKING:
    from .query import LazyFrame, WorkflowOperation


def _named_join_columns(join: WorkflowOperation, projection: WorkflowOperation) -> bool:
    """Group simple renames without changing which scope owns validation."""
    if (projection.kind != "select" or projection._declaration or projection.source_bindings
            or projection.projection_sql is not None or not projection.values):
        return False
    from .query import _RAW_SQL_FRAGMENT_BREAKOUT_KEYWORDS

    sides = ("f", "d")
    if join.kind == "join":
        if len(join.values) not in (6, 7):
            return False
        how, left, right = join.values[3:6]
        # Predicate expressions keep their own declaration. Do not change
        # the grammar or move their diagnostics behind a SELECT clause.
        if len(join.values) == 7 and join.values[6] and not re.fullmatch(
            r"f\.[a-zA-Z_]\w*\s*=\s*d\.[a-zA-Z_]\w*", join.values[6], re.ASCII,
        ):
            return False
        sides = (left,) if how in {"semi", "anti"} else (left, right)
    names = set()
    for item in projection.values:
        match = re.fullmatch(
            r"([a-z_]\w*)\.([a-z_]\w*)\s+as\s+([a-z_]\w*)", item, re.ASCII | re.IGNORECASE,
        )
        if not match:
            return False
        side, field, name = match.groups()
        # A rejected fragment or duplicate name must not preempt a join error.
        if side not in sides or name in names or any(
            token in {"as", "in", "over"} or token in _RAW_SQL_FRAGMENT_BREAKOUT_KEYWORDS
            for token in (side.lower(), field.lower(), name.lower())
        ):
            return False
        names.add(name)
    return True


def stage_groups(operations: tuple[WorkflowOperation, ...]):
    """Share declaration boundaries across native and portable rendering."""
    index = 0
    while index < len(operations):
        start = index
        if index + 1 < len(operations):
            kind = operations[index].kind
            following = operations[index + 1]
            if ((kind == "group_by" and following.kind == "aggregate")
                    or (kind in {"join", "join_asof"} and _named_join_columns(operations[index], following))):
                index += 1
        anchor = index
        if operations[index].kind == "aggregate":
            if index + 1 < len(operations) and operations[index + 1].kind == "having":
                index += 1
        index += 1
        yield anchor, operations[start:index]


def _output_names(
    projections: tuple[str, ...], previous: tuple[str, ...] | None,
) -> tuple[str, ...] | None:
    from . import query as q

    names: list[str] = []
    for expression in projections:
        if expression == "*":
            if previous is None:
                return None
            names.extend(previous)
            continue
        index = q._find_top_level_sql_keyword_outside_quotes(expression, "as")
        name = expression[index + 2:].strip() if index is not None else expression
        if not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*(?:\.[A-Za-z_][A-Za-z_0-9]*)?", name):
            return None
        names.append(name)
    return tuple(names)


def computed_columns(columns: tuple[str, ...], name: str) -> tuple[str, ...]:
    """Replace in place or append, relative to the immediate input."""
    return columns if name in columns else (*columns, name)


def projection(
    operation: WorkflowOperation, columns: tuple[str, ...] | None,
    grouping: tuple[str, ...] = (),
) -> tuple[str, ...] | None:
    """The projection of a SELECT stage, including legacy explicit projections."""
    kind, values = operation.kind, operation.values
    if kind == "select":
        if columns is None and operation.projection_sql is not None:
            return operation.projection_sql
        return values
    if kind == "aggregate":
        return (*grouping, *values)
    if kind == "window":
        return ("*", *values)
    if kind == "expression_project":
        return operation.projection_sql
    if kind == "with_column":
        name, expression = values
        if columns is None:
            return (f"* REPLACE OR ADD ({expression} AS {name})",)
        return tuple(f"{expression} AS {name}" if field == name else field
                     for field in computed_columns(columns, name))
    return None


def projected_names(
    items: tuple[str, ...], columns: tuple[str, ...] | None,
) -> tuple[str, ...] | None:
    return columns if items == ("*",) else _output_names(items, columns)


def output_columns(
    operation: WorkflowOperation, columns: tuple[str, ...] | None,
) -> tuple[str, ...] | None:
    """Propagate the declared output of a non-SELECT stage."""
    kind = operation.kind
    if kind in {"join", "join_asof", "pivot"}:
        return None
    if kind == "application_batch":
        return tuple(name for name, _ in operation.batch_function.output_schema)
    if kind == "duplicate_mask":
        return ("duplicated",)
    if kind not in {"expression_project", "melt", "explode", "rolling_window"}:
        return columns
    payload = json.loads(operation.values[0])
    if kind == "melt":
        return (*payload["id_columns"], payload["variable_column"], payload["value_column"])
    if kind == "rolling_window":
        return (payload["output_column"],)
    if kind == "explode":
        if columns is not None and "element_field" in payload:
            return tuple(payload["output_column"] if name == payload["column"] else name
                         for name in columns)
        return columns
    selected = payload["columns"]
    if selected != "*":
        columns = tuple(selected.split(",") if isinstance(selected, str) else selected)
    if columns is not None:
        for rewrite in payload["rewrites"]:
            if rewrite["kind"] == "row_number":
                columns = computed_columns(columns, rewrite["target_column"])
    return columns


def visible_columns(frame: LazyFrame) -> tuple[str, ...] | None:
    """Only names fixed by the resident source or an explicit stage are authoritative."""
    columns = input_columns(frame.source)
    for anchor, group in stage_groups(frame.operations):
        operation = frame.operations[anchor]
        grouping = group[0].values if group[0].kind == "group_by" else ()
        items = projection(operation, columns, grouping)
        columns = (output_columns(operation, columns) if items is None
                   else projected_names(items, columns))
    return columns


# Both public spellings enter sql_relation_unary::operation in Rust. Only
# the portable description quotes the options as SQL string literals.
_UNARY = {
    "distinct": "DISTINCT_ROWS", "drop_duplicates": "DROP_DUPLICATES",
    "duplicate_mask": "DUPLICATED", "tail": "TAIL", "sample": "SAMPLE",
    "expression_project": "REWRITE", "melt": "MELT", "rolling_window": "ROLLING",
    "explode": "EXPLODE", "pivot": "PIVOT",
}


class UnaryRequest(NamedTuple):
    function: str
    options: str
    keep: str | None = None


def unary_request(operation: WorkflowOperation) -> UnaryRequest | None:
    from . import query as q

    kind, values = operation.kind, operation.values
    function = _UNARY.get(kind)
    if function is None or (kind == "expression_project" and operation.projection_sql is not None):
        return None
    if kind == "distinct":
        return UnaryRequest(function, "*")
    if kind in {"drop_duplicates", "duplicate_mask"}:
        keys, keep = q._duplicate_mask_operation_parts(values)
        return None if keys is None else UnaryRequest(function, ",".join(keys), keep)
    if kind == "sample":
        from ._workflow_sampling import _sample_operation_parts
        parts = _sample_operation_parts(values)
        if parts is None:
            return None
        count, fraction, seed, replace, weights = parts
        payload = {"seed": seed, "replace": replace}
        payload["n" if count is not None else "fraction"] = count if count is not None else fraction
        if weights is not None:
            payload["weights"] = weights
        return UnaryRequest(function, json.dumps(payload, separators=(",", ":")))
    return UnaryRequest(function, values[0])
