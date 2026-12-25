# SPDX-License-Identifier: Apache-2.0
"""Lower exact grouped change maintenance to ordinary native relations.

A checkpoint is a typed Vortex relation. Python plans the signed reduction,
checks a single summary row and never accumulates or serializes group keys.
"""

from __future__ import annotations

from typing import Any


def _identifier(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _signed_sum(value: str, op: str | None, *, nullable: bool = False) -> str:
    # Cast before negation (including INT64_MIN) and before SUM. An ordinary
    # integer SUM can already have rounded by the time the caller sees it.
    exact = f"CAST({value} AS DECIMAL(38,0))"
    if nullable:
        exact = f"CASE WHEN {value} IS NULL THEN CAST(0 AS DECIMAL(38,0)) ELSE {exact} END"
    if op is not None:
        exact = f"CASE WHEN {op} = 'delete' THEN -{exact} ELSE {exact} END"
    return f"SUM({exact})"


def reduce_groups(
    ctx: Any,
    source: Any,
    previous: Any | None,
    *,
    group_by: tuple[str, ...],
    sum_columns: tuple[str, ...],
    operation: str | None,
) -> Any:
    """Combine one signed change scan with at most one row per prior group."""
    keys = ", ".join(map(_identifier, group_by))
    op = _identifier(operation) if operation is not None else None
    measures = {"__sl_rows": _signed_sum("1", op)}
    for i, name in enumerate(sum_columns):
        value = _identifier(name)
        measures[f"__sl_nn_{i}"] = _signed_sum(f"CASE WHEN {value} IS NULL THEN 0 ELSE 1 END", op)
        measures[f"__sl_sum_{i}"] = _signed_sum(value, op, nullable=True)

    invalid = f"CASE WHEN {op} IN ('insert', 'delete') THEN 0 ELSE 1 END" if op else "0"
    expressions = ", ".join(f"{expression} AS {alias}" for alias, expression in measures.items())
    query = (
        f"SELECT {keys}, {expressions}, MAX({invalid}) AS __sl_invalid "
        f"FROM changes GROUP BY {keys}"
    )
    relations = {"changes": source}
    if previous is not None:
        # A fully retracted group stays in the file for validation, then
        # disappears at both readers. It cannot grow with the change history.
        relations["prior_groups"] = previous
        merged = ", ".join(f"SUM({alias}) AS {alias}" for alias in measures)
        query = (
            f"SELECT {keys}, {merged}, MAX(__sl_invalid) AS __sl_invalid FROM ("
            f"SELECT {keys}, {', '.join(measures)}, __sl_invalid "
            f"FROM prior_groups WHERE __sl_rows > 0 UNION ALL {query}"
            f") AS combined GROUP BY {keys}"
        )
    return ctx.sql(query, relations=relations)


def group_checks(ctx: Any, state: Any, sum_count: int, limit: int) -> Any:
    """Inspect all state before publication, returning only scalar evidence."""
    inconsistent = ["__sl_rows < 0"]
    overflow = []
    for i in range(sum_count):
        nn, total = f"__sl_nn_{i}", f"__sl_sum_{i}"
        inconsistent.extend([f"{nn} < 0", f"{nn} > __sl_rows", f"({nn} = 0 AND {total} <> 0)"])
        overflow.extend([f"{total} < -{limit}", f"{total} > {limit}"])
    bounds = " OR ".join(overflow) or "1 = 0"
    query = (
        "SELECT MAX(__sl_invalid) AS invalid_op, "
        f"MAX(CASE WHEN {' OR '.join(inconsistent)} THEN 1 ELSE 0 END) AS inconsistent, "
        f"MAX(CASE WHEN {bounds} THEN 1 ELSE 0 END) AS too_large, "
        "COUNT(CASE WHEN __sl_rows > 0 THEN 1 ELSE NULL END) AS groups_kept "
        "FROM retained"
    )
    return ctx.sql(query, relations={"retained": state})


def project_groups(
    ctx: Any, state: Any, *, group_by: tuple[str, ...], count_name: str, sum_names: tuple[str, ...],
) -> Any:
    """Expose the complete snapshot, including NULL for all-null groups."""
    keys = ", ".join(map(_identifier, group_by))
    ordering = ", ".join(f"{_identifier(key)} NULLS FIRST" for key in group_by)
    fields = [keys, f"CAST(__sl_rows AS UINT64) AS {_identifier(count_name)}"]
    for i, name in enumerate(sum_names):
        fields.append(
            f"CASE WHEN __sl_nn_{i} = 0 THEN NULL ELSE CAST(__sl_sum_{i} AS BIGINT) END "
            f"AS {_identifier(name)}"
        )
    return ctx.sql(
        f"SELECT {', '.join(fields)} FROM retained WHERE __sl_rows > 0 ORDER BY {ordering}",
        relations={"retained": state},
    )
