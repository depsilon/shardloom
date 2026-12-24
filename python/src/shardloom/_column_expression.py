# SPDX-License-Identifier: Apache-2.0
"""Typed column and predicate declarations for the shared lazy frame."""

from __future__ import annotations

import operator as _operator
from dataclasses import field
from typing import TYPE_CHECKING as _TYPE_CHECKING

from . import _deferred_expression as _deferred
from ._compat import dataclass
from ._exports import DeferredMethod as _DeferredMethod
from .execution_resources import ExecutionResourceLimits
from .query import (
    WorkflowSource, _expression_inputs, _normalize_expression_column,
    _normalize_output_column_name, _parenthesize_numeric_operand,
    _predicate_sql, _sql_literal, _sql_numeric_literal,
)


@dataclass(frozen=True, slots=True)
class PredicateExpression(_deferred.ExpressionInputs):
    """A scoped SQL predicate expression for ShardLoom local-source smokes."""

    sql: str
    source_bindings: tuple[WorkflowSource, ...] = ()
    resource_limits: ExecutionResourceLimits | None = None
    _declaration: _deferred.Scalar | None = field(default=None, init=False, repr=False, compare=False)

    def __str__(self) -> str:
        return self.sql

    def alias(self, name: str) -> "ColumnExpression":
        """Project this native Boolean expression under an explicit field name."""
        return _aliased_column(self, name)

    def __and__(self, other: object) -> "PredicateExpression":
        """Return a scoped logical AND predicate."""

        return _logical_predicate(self, "AND", _operator.and_, other)

    def __or__(self, other: object) -> "PredicateExpression":
        """Return a scoped logical OR predicate."""

        return _logical_predicate(self, "OR", _operator.or_, other)

    def __invert__(self) -> "PredicateExpression":
        """Return a scoped logical NOT predicate."""

        return _deferred.attach(
            PredicateExpression(f"NOT {self.sql}", self.source_bindings, self.resource_limits),
            _deferred.compose(_operator.invert, self._declaration),
        )


def _logical_predicate(left, token, constructor, right):
    result = PredicateExpression(
        f"({left.sql} {token} {_predicate_sql(right)})", *_expression_inputs(left, right),
    )
    child = right._declaration if isinstance(right, (PredicateExpression, ColumnExpression)) else None
    return _deferred.attach(result, _deferred.compose(constructor, left._declaration, child))


def _aliased_column(expression, name):
    name = _normalize_output_column_name(name)
    result = ColumnExpression(
        f"{expression.sql} AS {name}", expression.source_bindings, expression.resource_limits
    )
    if isinstance(expression, ColumnExpression) and expression._measure is not None:
        from . import _reductions
        return _reductions.aliased(result, expression._measure, name)
    return _deferred.attach(result, _deferred.alias(expression._declaration, name))


def _scalar_operand(value):
    if isinstance(value, (ColumnExpression, PredicateExpression)):
        return value._declaration
    return _deferred.literal(value)


_BINARY_CONSTRUCTORS = {
    "=": _operator.eq, "!=": _operator.ne, "<": _operator.lt, "<=": _operator.le,
    ">": _operator.gt, ">=": _operator.ge, "+": _operator.add, "-": _operator.sub,
    "*": _operator.mul, "/": _operator.truediv, "%": _operator.mod,
}


if _TYPE_CHECKING:
    from ._scalar_expressions import ScalarExpressions as _ScalarExpressions
    from ._text_expressions import TextExpressions as _TextExpressions
    from ._temporal_expressions import TemporalExpressions as _TemporalExpressions
    from ._subquery_predicates import RelationPredicates as _RelationPredicates
    from ._window_expressions import WindowExpressions as _WindowExpressions

    class _ColumnMethods(
        _ScalarExpressions, _TextExpressions, _TemporalExpressions, _RelationPredicates, _WindowExpressions,
    ):
        pass
else:
    class _ColumnMethods:
        """Bind optional expression methods on first use without opening a session."""

        __slots__ = ()

        _DeferredMethod.install(locals(), "_scalar_expressions", "ScalarExpressions", (
            "decimal_rescale", "_decimal_binary", "decimal_add", "decimal_subtract",
            "decimal_multiply", "decimal_divide", "filter", "is_true", "is_false", "is_not_true",
            "is_not_false", "fill_null", "null_if", "isin", "_membership", "not_in", "between",
            "cast", "try_cast", "_cast",
        ))
        _DeferredMethod.install(locals(), "_window_expressions", "WindowExpressions", (
            "over", "forward_fill", "backward_fill", "interpolate_linear",
        ))
        _DeferredMethod.install(locals(), "_text_expressions", "TextExpressions", (
            "like", "not_like", "rlike", "not_rlike", "regex", "not_regex", "matches",
            "not_matches", "contains", "not_contains", "startswith", "not_startswith", "endswith",
            "not_endswith", "lower", "upper", "trim", "url_domain", "regex_domain", "length",
            "concat", "substr", "substring", "left", "right", "replace", "unhex", "from_base64",
            "byte_length",
        ))
        _DeferredMethod.install(locals(), "_temporal_expressions", "TemporalExpressions", (
            "date_add_days", "date_sub_days", "timestamp_add_seconds", "timestamp_sub_seconds",
            "date_diff_days", "timestamp_diff_seconds", "date_year", "date_month", "date_day",
            "timestamp_year", "timestamp_month", "timestamp_day", "timestamp_hour",
            "timestamp_minute", "extract_minute", "date_trunc_minute", "timestamp_second",
            "temporal_extract", "temporal_trunc", "temporal_bucket", "calendar_add_days",
            "calendar_add_months", "temporal_add_duration", "temporal_sub_duration",
            "timestamp_difference", "timestamp_assign_timezone", "timestamp_convert_timezone",
            "timestamp_remove_timezone", "_temporal_call",
        ))
        _DeferredMethod.install(locals(), "_subquery_predicates", "RelationPredicates", (
            "isin_source", "any_source", "all_source", "not_in_source",
        ))


@dataclass(frozen=True, slots=True)
class ColumnExpression(_ColumnMethods, _deferred.ExpressionInputs):
    """A scoped column expression for Python query-builder predicates."""

    sql: str
    source_bindings: tuple[WorkflowSource, ...] = ()
    resource_limits: ExecutionResourceLimits | None = None
    _declaration: _deferred.Scalar | None = field(default=None, init=False, repr=False, compare=False)
    _measure: _deferred.Measure | None = field(default=None, init=False, repr=False, compare=False)
    _cast_target: str = field(default="", init=False, repr=False, compare=False)
    _window_function: tuple[str, str | None, int | None] | None = field(
        default=None, init=False, repr=False, compare=False,
    )

    def __str__(self) -> str:
        return self.sql

    def alias(self, name: str) -> "ColumnExpression":
        """Name a native projection without evaluating the expression."""
        return _aliased_column(self, name)

    def __eq__(self, value: object) -> PredicateExpression:  # type: ignore[override]
        if value is None:
            return self.is_null()
        return self._compare("=", value)

    def __ne__(self, value: object) -> PredicateExpression:  # type: ignore[override]
        if value is None:
            return self.is_not_null()
        return self._compare("!=", value)

    def __lt__(self, value: object) -> PredicateExpression:
        return self._compare("<", value)

    def __le__(self, value: object) -> PredicateExpression:
        return self._compare("<=", value)

    def __gt__(self, value: object) -> PredicateExpression:
        return self._compare(">", value)

    def __ge__(self, value: object) -> PredicateExpression:
        return self._compare(">=", value)

    def _comparison_literal(self, value: object, *, nullable: bool = False) -> str:
        if value is None and nullable:
            return "NULL"
        text = _sql_literal(value)
        # An untyped SQL number opposite a decimal cast supplies exact digits.
        # A Python float has already been rounded. Carry its type over the wire.
        if isinstance(value, float) and self._cast_target.startswith("decimal128("):
            return f"CAST({text} AS float64)"
        return text

    def _compare(self, operator: str, value: object) -> PredicateExpression:
        rhs = self._comparison_rhs(value)
        result = PredicateExpression(
            f"{self.sql} {operator} {rhs}", *_expression_inputs(self, value),
        )
        return _deferred.attach(result, self._binary_declaration(operator, value))

    def _binary_declaration(self, token, value):
        return _deferred.compose(_BINARY_CONSTRUCTORS[token], self._declaration, _scalar_operand(value))

    def _numeric_binary(self, operator: str, value: object) -> "ColumnExpression":
        rhs = (
            _parenthesize_numeric_operand(value.sql)
            if isinstance(value, ColumnExpression)
            else _sql_numeric_literal(value)
        )
        result = ColumnExpression(
            f"{_parenthesize_numeric_operand(self.sql)} {operator} {rhs}",
            *_expression_inputs(self, value),
        )
        return _deferred.attach(result, self._binary_declaration(operator, value))

    def __add__(self, value: object) -> "ColumnExpression":
        """Return a scoped numeric addition expression for predicates."""

        return self._numeric_binary("+", value)

    def __sub__(self, value: object) -> "ColumnExpression":
        """Return a scoped numeric subtraction expression for predicates."""

        return self._numeric_binary("-", value)

    def __mul__(self, value: object) -> "ColumnExpression":
        """Return a scoped numeric multiplication expression for predicates."""

        return self._numeric_binary("*", value)

    def __truediv__(self, value: object) -> "ColumnExpression":
        """Return a scoped numeric division expression for predicates."""

        return self._numeric_binary("/", value)

    def __mod__(self, value: object) -> "ColumnExpression":
        """Declare native remainder, retaining SQL sign and null semantics."""

        return self._numeric_binary("%", value)

    def __abs__(self) -> "ColumnExpression":
        """Return a scoped `ABS(column)` numeric absolute-value expression."""

        return self.abs()

    def __neg__(self) -> "ColumnExpression":
        """Return a checked native numeric negation expression."""

        return _deferred.attach(
            ColumnExpression(f"-({self.sql})", self.source_bindings, self.resource_limits),
            _deferred.compose(_operator.neg, self._declaration),
        )

    def _unary_call(self, name, result_type):
        return _deferred.attach(
            result_type(f"{name}({self.sql})", self.source_bindings, self.resource_limits),
            _deferred.call(name.lower(), self._declaration),
        )

    def abs(self) -> "ColumnExpression":
        """Return a scoped `ABS(column)` numeric absolute-value expression."""

        return self._unary_call("ABS", ColumnExpression)

    def floor(self) -> "ColumnExpression":
        """Return a scoped `FLOOR(column)` numeric rounding expression."""

        return self._unary_call("FLOOR", ColumnExpression)

    def ceil(self) -> "ColumnExpression":
        """Return a scoped `CEIL(column)` numeric rounding expression."""

        return self._unary_call("CEIL", ColumnExpression)

    def round(self) -> "ColumnExpression":
        """Return a scoped `ROUND(column)` numeric rounding expression."""

        return self._unary_call("ROUND", ColumnExpression)

    def is_null(self) -> PredicateExpression:
        """Return a scoped `IS NULL` predicate."""

        return _deferred.attach(
            PredicateExpression(f"{self.sql} IS NULL", self.source_bindings, self.resource_limits),
            _deferred.compose(_operator.methodcaller("is_null"), self._declaration),
        )

    def is_nan(self) -> PredicateExpression:
        """Classify floating NaN values, propagating NULL validity."""
        return self._unary_call("IS_NAN", PredicateExpression)

    def is_infinite(self) -> PredicateExpression:
        """Classify either floating infinity, propagating NULL validity."""
        return self._unary_call("IS_INFINITE", PredicateExpression)

    def is_finite(self) -> PredicateExpression:
        """Classify finite floating values, propagating NULL validity."""
        return self._unary_call("IS_FINITE", PredicateExpression)

    def signbit(self) -> PredicateExpression:
        """Observe a floating value's sign bit, including zero and NaN."""
        return self._unary_call("SIGNBIT", PredicateExpression)

    def is_not_null(self) -> PredicateExpression:
        """Return a scoped `IS NOT NULL` predicate."""

        return _deferred.attach(
            PredicateExpression(f"{self.sql} IS NOT NULL", self.source_bindings, self.resource_limits),
            _deferred.compose(_operator.methodcaller("is_not_null"), self._declaration),
        )

    def is_distinct_from(self, value: object) -> PredicateExpression:
        """Return a scoped SQL `IS DISTINCT FROM` null-safe comparison."""

        return PredicateExpression(
            f"{self.sql} IS DISTINCT FROM {self._comparison_rhs(value, nullable=True)}",
            *_expression_inputs(self, value),
        )

    def is_not_distinct_from(self, value: object) -> PredicateExpression:
        """Return a scoped SQL `IS NOT DISTINCT FROM` null-safe comparison."""

        return PredicateExpression(
            f"{self.sql} IS NOT DISTINCT FROM {self._comparison_rhs(value, nullable=True)}",
            *_expression_inputs(self, value),
        )

    def _comparison_rhs(self, value: object, *, nullable: bool = False) -> str:
        return (
            _parenthesize_numeric_operand(value.sql)
            if isinstance(value, ColumnExpression)
            else self._comparison_literal(value, nullable=nullable)
        )


def col(name: object) -> ColumnExpression:
    """Return a scoped column expression for local ShardLoom predicates."""

    name = _normalize_expression_column(name)
    return _deferred.attach(ColumnExpression(name), _deferred.column(name))


def column(name: object) -> ColumnExpression:
    """Alias for `col(...)`."""

    return col(name)
