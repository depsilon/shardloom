# SPDX-License-Identifier: Apache-2.0
"""Optional scalar expressions lowered to the shared declaration owner."""

from __future__ import annotations

import operator as _operator

from . import _deferred_expression as _deferred
from ._result_schema import ResultType
from ._temporal import parse_temporal_declaration
from .query import (
    ColumnExpression, PredicateExpression, _expression_inputs, _is_non_string_sequence,
    _require_non_empty, _sql_case_branch, _sql_string_literal, col,
)


class ScalarExpressions:
    """Column methods for explicit conversion, membership and null handling."""

    def decimal_rescale(self, precision, scale, rounding) -> "ColumnExpression":
        """Declare native decimal rescaling with explicit precision and rounding."""
        precision, scale, rounding = _decimal_controls(precision, scale, rounding)
        return ColumnExpression(
            f"DECIMAL_RESCALE({self.sql}, {precision}, {scale}, {_sql_string_literal(rounding)})",
            self.source_bindings, resource_limits=self.resource_limits,
        )

    def _decimal_binary(self, name, other, precision, scale, rounding) -> "ColumnExpression":
        precision, scale, rounding = _decimal_controls(precision, scale, rounding)
        rhs = other if isinstance(other, ColumnExpression) else col(other)
        return ColumnExpression(
            f"{name}({self.sql},{rhs.sql},{precision},{scale},{_sql_string_literal(rounding)})",
            *_expression_inputs(self, rhs),
        )

    def decimal_add(self, other, precision, scale, rounding) -> "ColumnExpression":
        """Declare native decimal addition with explicit output controls."""
        return self._decimal_binary("DECIMAL_ADD", other, precision, scale, rounding)

    def decimal_subtract(self, other, precision, scale, rounding) -> "ColumnExpression":
        """Declare native decimal subtraction with explicit output controls."""
        return self._decimal_binary("DECIMAL_SUBTRACT", other, precision, scale, rounding)

    def decimal_multiply(self, other, precision, scale, rounding) -> "ColumnExpression":
        """Declare native decimal multiplication with explicit output controls."""
        return self._decimal_binary("DECIMAL_MULTIPLY", other, precision, scale, rounding)

    def decimal_divide(self, other, precision, scale, rounding) -> "ColumnExpression":
        """Declare native decimal division with explicit output controls."""
        return self._decimal_binary("DECIMAL_DIVIDE", other, precision, scale, rounding)

    def filter(self, predicate) -> "ColumnExpression":
        """Declare aggregate-local FILTER; false and NULL predicate values exclude rows."""
        if not isinstance(predicate, (PredicateExpression, ColumnExpression)):
            raise TypeError("aggregate filter requires a PredicateExpression or ColumnExpression")
        result = ColumnExpression(
            f"{self.sql} FILTER (WHERE {predicate.sql})",
            *_expression_inputs(self, predicate),
        )
        from . import _reductions
        return _reductions.filtered(result, self._measure, predicate)

    def is_true(self) -> PredicateExpression:
        """Return a scoped SQL boolean truth predicate."""

        return PredicateExpression(f"{self.sql} IS TRUE", self.source_bindings, resource_limits=self.resource_limits)

    def is_false(self) -> PredicateExpression:
        """Return a scoped SQL boolean false predicate."""

        return PredicateExpression(f"{self.sql} IS FALSE", self.source_bindings, resource_limits=self.resource_limits)

    def is_not_true(self) -> PredicateExpression:
        """Return a scoped SQL `IS NOT TRUE` predicate."""

        return PredicateExpression(f"{self.sql} IS NOT TRUE", self.source_bindings, resource_limits=self.resource_limits)

    def is_not_false(self) -> PredicateExpression:
        """Return a scoped SQL `IS NOT FALSE` predicate."""

        return PredicateExpression(f"{self.sql} IS NOT FALSE", self.source_bindings, resource_limits=self.resource_limits)

    def fill_null(self, value: object) -> "ColumnExpression":
        """Return a `COALESCE` expression with a scalar value or expression."""

        return ColumnExpression(
            f"COALESCE({self.sql}, {_sql_case_branch(value)})",
            *_expression_inputs(self, value),
        )

    def null_if(self, value: object) -> "ColumnExpression":
        """Return a scoped `NULLIF(column, literal)` null-cleanup expression."""

        return ColumnExpression(
            f"NULLIF({self.sql}, {_sql_case_branch(value)})",
            *_expression_inputs(self, value),
        )

    def isin(self, *values: object) -> PredicateExpression:
        """Return a scoped bounded `IN (...)` predicate."""

        return self._membership("IN", values)

    def _membership(self, operator: str, values: tuple[object, ...]) -> PredicateExpression:
        joined = ",".join(
            self._comparison_literal(value, nullable=True) for value in _normalize_in_values(values)
        )
        return PredicateExpression(
            f"{self.sql} {operator} ({joined})", self.source_bindings, resource_limits=self.resource_limits,
        )

    def not_in(self, *values: object) -> PredicateExpression:
        """Return a scoped bounded `NOT IN (...)` predicate."""

        return self._membership("NOT IN", values)

    def between(self, lower: object, upper: object) -> PredicateExpression:
        """Return a scoped inclusive range predicate.

        The expression lowers to an admitted `>=` / `<=` predicate pair so the
        CLI remains responsible for runtime admission, evidence, and blockers.
        """

        return PredicateExpression(
            f"({self.sql} >= {self._comparison_literal(lower)} AND {self.sql} <= {self._comparison_literal(upper)})",
            *_expression_inputs(self, lower, upper),
        )

    def cast(self, dtype: object) -> "ColumnExpression":
        """Return a scoped `CAST(column AS dtype)` expression for comparisons."""

        return self._cast(dtype, tolerant=False)

    def try_cast(self, dtype: object) -> "ColumnExpression":
        """Return a scoped `TRY_CAST(column AS dtype)` expression for dirty values."""

        return self._cast(dtype, tolerant=True)

    def _cast(self, dtype, *, tolerant):
        normalized_dtype = _normalize_cast_dtype(dtype)
        function = "TRY_CAST" if tolerant else "CAST"
        result = ColumnExpression(
            f"{function}({self.sql} AS {normalized_dtype})", self.source_bindings, self.resource_limits,
        )
        object.__setattr__(result, "_cast_target", normalized_dtype)
        return _deferred.attach(
            result,
            _deferred.compose(_operator.methodcaller("cast", normalized_dtype, tolerant=tolerant), self._declaration),
        )


def _normalize_cast_dtype(value: object) -> str:
    if isinstance(value, ResultType):
        value = "boolean" if value.name == "bool" else value.label
    raw_dtype = _require_non_empty("cast dtype", value)
    temporal = parse_temporal_declaration(raw_dtype)
    if temporal is not None:
        return temporal
    dtype = raw_dtype.lower()
    if dtype == "timestamp":
        dtype = "timestamp_micros"
    if dtype in {"blob", "varbinary"}:
        dtype = "binary"
    decimal_dtype = _normalize_decimal_cast_dtype(dtype)
    if decimal_dtype is not None:
        return decimal_dtype
    if dtype not in {
        "int64",
        "uint64",
        "float64",
        "utf8",
        "boolean",
        "date32",
        "timestamp_micros",
        "binary",
    }:
        raise ValueError(
            "cast dtype must be one of ('int64', 'uint64', 'float64', 'utf8', 'boolean', 'date32', 'timestamp_micros', 'binary', 'decimal128(p,s)')"
        )
    return dtype


def _normalize_decimal_cast_dtype(dtype: str) -> str | None:
    compact = "".join(dtype.split())
    names = ("decimal128", "decimal", "numeric")
    name = compact.split("(", 1)[0]
    if name not in names:
        return None
    if "(" not in compact:
        return "decimal128(38,0)"
    if not compact.endswith(")"):
        raise ValueError("decimal cast dtype must use decimal128(precision,scale)")
    args = compact[compact.find("(") + 1 : -1].split(",")
    if len(args) != 2:
        raise ValueError("decimal cast dtype must use decimal128(precision,scale)")
    try:
        precision = int(args[0])
        scale = int(args[1])
    except ValueError as exc:
        raise ValueError("decimal cast precision and scale must be integers") from exc
    if precision < 1 or precision > 38 or scale < 0 or scale > precision:
        raise ValueError(
            "decimal cast precision/scale must satisfy 1 <= precision <= 38 and 0 <= scale <= precision"
        )
    return f"decimal128({precision},{scale})"


def _decimal_controls(precision, scale, rounding):
    if type(precision) is not int:
        raise TypeError("decimal precision must be an integer")
    if not 1 <= precision <= 38:
        raise ValueError("decimal precision must be between 1 and 38")
    if type(scale) is not int:
        raise TypeError("decimal scale must be an integer")
    if not 0 <= scale <= precision:
        raise ValueError("decimal scale must be between 0 and precision")
    if type(rounding) is not str:
        raise TypeError("decimal rounding must be a string")
    if rounding not in {"exact", "half_even", "half_away", "toward_zero", "floor", "ceil"}:
        raise ValueError("unsupported decimal rounding mode")
    return precision, scale, rounding


def _normalize_in_values(values: tuple[object, ...]) -> tuple[object, ...]:
    if len(values) == 1 and _is_non_string_sequence(values[0]):
        normalized = tuple(values[0])
    else:
        normalized = values
    if not normalized:
        raise ValueError("IN predicates require at least one value")
    if len(normalized) > 32:
        raise ValueError("IN predicates admit at most 32 values")
    return normalized
