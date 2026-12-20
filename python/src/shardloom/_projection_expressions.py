# SPDX-License-Identifier: Apache-2.0
"""Optional projection constructors for the shared expression binder."""

from __future__ import annotations

from ._compat import dataclass
from .query import (
    ColumnExpression, _expression_inputs, _is_non_string_sequence, _normalize_expression_column,
    _predicate_sql, _require_non_empty, _sql_case_branch, _sql_literal, col,
)


@dataclass(frozen=True, slots=True)
class ComplexProjectionExpression:
    """A scoped ARRAY or STRUCT projection expression for local-source rows."""

    sql: str

    def __str__(self) -> str:
        return self.sql


def typed_scalar_udf(udf_id: object, column: object) -> ColumnExpression:
    """Return an admitted typed deterministic scalar UDF expression.

    The v1 runtime admits only built-in ShardLoom UDF fixtures with declared
    dtype/null/effect metadata. This helper does not execute Python code; it
    lowers the declared fixture into the native expression-project route.
    """

    normalized_id = _require_non_empty("typed scalar UDF id", udf_id).strip()
    source_column = _normalize_expression_column(
        column.sql if isinstance(column, ColumnExpression) else column
    )
    if normalized_id != "sl_fixture_double_i64":
        raise ValueError(
            "typed scalar UDF must be the admitted built-in sl_fixture_double_i64 fixture"
        )
    return ColumnExpression(f"{source_column} * 2", *_expression_inputs(column))


def fixture_double_i64(column: object) -> ColumnExpression:
    """Return the admitted `sl_fixture_double_i64` typed scalar UDF expression."""

    return typed_scalar_udf("sl_fixture_double_i64", column)


def case_when(predicate: object, then_value: object, else_value: object) -> ColumnExpression:
    """Return a scoped single-branch `CASE WHEN` computed-column expression."""

    then_branch = _sql_case_branch(then_value)
    else_branch = _sql_case_branch(else_value)
    return ColumnExpression(
        f"CASE WHEN {_predicate_sql(predicate)} THEN {then_branch} ELSE {else_branch} END",
        *_expression_inputs(predicate, then_value, else_value),
    )


def count_distinct(column_expression: object) -> ColumnExpression:
    """Declare exact COUNT DISTINCT through the shared native aggregate binder."""

    from . import _reductions
    operand = column_expression if isinstance(column_expression, ColumnExpression) else col(column_expression)
    result = ColumnExpression(f"count(DISTINCT {operand.sql})", operand.source_bindings, operand.resource_limits)
    return _reductions.declare(result, "count_distinct", operand)


def null_if(column_expression: object, value: object) -> ColumnExpression:
    """Return a scoped `NULLIF(column, literal)` computed-column expression."""

    if not isinstance(column_expression, ColumnExpression):
        raise TypeError("null_if requires a shardloom column expression")
    return column_expression.null_if(value)


def try_cast(column_expression: object, dtype: object) -> ColumnExpression:
    """Return a scoped `TRY_CAST(column AS dtype)` dirty-value expression."""

    if not isinstance(column_expression, ColumnExpression):
        raise TypeError("try_cast requires a shardloom column expression")
    return column_expression.try_cast(dtype)


def array(*values: object) -> ComplexProjectionExpression:
    """Return a scoped `ARRAY[...]` projection over scalar SQL literals."""

    if len(values) == 1 and _is_non_string_sequence(values[0]):
        raw_values = tuple(values[0])
    else:
        raw_values = values
    elements = ",".join(_sql_complex_projection_literal(value) for value in raw_values)
    return ComplexProjectionExpression(f"ARRAY[{elements}]")


def struct(*columns: object) -> ComplexProjectionExpression:
    """Return a scoped `STRUCT(...)` projection over source columns."""

    if len(columns) == 1 and _is_non_string_sequence(columns[0]):
        raw_columns = tuple(columns[0])
    else:
        raw_columns = columns
    if not raw_columns:
        raise ValueError("struct projection requires at least one source column")
    normalized = tuple(_normalize_expression_column(column) for column in raw_columns)
    if len(set(normalized)) != len(normalized):
        raise ValueError("struct projection source columns must be unique")
    return ComplexProjectionExpression(f"STRUCT({', '.join(normalized)})")


def abs(column_expression: object) -> ColumnExpression:
    """Return a scoped `ABS(column)` numeric absolute-value expression."""

    if not isinstance(column_expression, ColumnExpression):
        raise TypeError("abs requires a shardloom column expression")
    return column_expression.abs()


def floor(column_expression: object) -> ColumnExpression:
    """Return a scoped `FLOOR(column)` numeric rounding expression."""

    if not isinstance(column_expression, ColumnExpression):
        raise TypeError("floor requires a shardloom column expression")
    return column_expression.floor()


def ceil(column_expression: object) -> ColumnExpression:
    """Return a scoped `CEIL(column)` numeric rounding expression."""

    if not isinstance(column_expression, ColumnExpression):
        raise TypeError("ceil requires a shardloom column expression")
    return column_expression.ceil()


def round(column_expression: object) -> ColumnExpression:  # type: ignore[override]
    """Return a scoped `ROUND(column)` numeric rounding expression."""

    if not isinstance(column_expression, ColumnExpression):
        raise TypeError("round requires a shardloom column expression")
    return column_expression.round()


def _sql_complex_projection_literal(value: object) -> str:
    if value is None:
        return "NULL"
    return _sql_literal(value)
