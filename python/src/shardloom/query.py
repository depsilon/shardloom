"""Lazy workflow planning helpers for the ShardLoom Python surface."""

from __future__ import annotations

import ast
import builtins
import importlib
import json
import math
import operator as _operator
import os
import re
from dataclasses import field, replace as _dataclass_replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING as _TYPE_CHECKING
from typing import Any, Iterable, Mapping, Sequence, Union, cast

from ._compat import dataclass
from . import _deferred_expression as _deferred
from . import _sql_ast
from . import _workflow_reports as _reports
from ._native_backend import NativePlanState
from ._workflow_io import (
    SUPPORTED_SOURCE_FORMATS, _TABLE_SELECTORS, _embedded_vortex_input_uri,
    _is_declared_local_source, _is_local_vortex_source_ref, _normalize_local_output_format,
    _prepare_vortex_schema_hints,
    _public_workflow_default_execution_policy, _public_workflow_input_format,
    _public_write_request_for_format, _source_format_for_local_source_ref,
    _source_format_for_sql_input_ref, _source_kind_from_path, _workflow_source_bindings,
)
from ._result_schema import ResultType, arrow_table, python_rows, schema_fields
from ._temporal import parse_temporal_declaration
from .errors import ShardLoomProtocolError
from . import client as _client
from ._exports import deferred_exports as _deferred_exports
from .client import (
    Binary,
    CommandPart,
    DEFAULT_PROFILE_ORDER,
    PublicWorkflowExecution,
    PublicWorkflowRoute,
    ShardLoomClient,
    _jsonl_object_rows,
    _required_field,
)
from .models import (
    ClaimSummary,
    Diagnostic,
    EvidenceSummary,
    OutputEnvelope,
    RuntimeActivationSummary,
)
from .execution_resources import (
    ExecutionResourceLimits, ExecutionResources, merge_resource_limits,
    optional_resources, resolve_resources,
)

_NATIVE_USIZE_MAX = (1 << 64) - 1
MAX_DATE_ARITHMETIC_DAYS = 366_000
MAX_TIMESTAMP_ARITHMETIC_SECONDS = MAX_DATE_ARITHMETIC_DAYS * 86_400
_INTERVAL_SECOND_MULTIPLIERS = {
    "DAY": 86_400,
    "HOUR": 3_600,
    "MINUTE": 60,
    "SECOND": 1,
}
_SORT_NULLS_TOKEN_PREFIX = "__sort_nulls__:"
_RAW_SQL_FRAGMENT_BREAKOUT_KEYWORDS = (
    "select",
    "from",
    "where",
    "join",
    "group by",
    "having",
    "order by",
    "limit",
    "union",
    "intersect",
    "except",
    "with",
)
_RAW_SQL_FRAGMENT_BREAKOUT_TOKENS = (";", "--", "/*", "*/")


@dataclass(frozen=True, slots=True)
class SqlRelation:
    """Immutable SQL syntax, typed values and named relation snapshots."""

    statement: str
    source_bindings: tuple["WorkflowSource", ...] = ()
    relations: tuple[tuple[str, "LazyFrame"], ...] = ()
    parameters: tuple[tuple[str, object], ...] = ()
    input_uri: str | None = None
    input_format: str | None = None


@dataclass(frozen=True, slots=True)
class WorkflowSource:
    """A declared workflow source that is not read during construction."""

    source_format: str
    uri: str
    schema: tuple[tuple[str, str], ...] = ()
    memory_input: tuple[tuple[str, object], ...] = ()
    batch_input: object | None = None
    native_input: object | None = field(default=None, repr=False, compare=False)
    _bound_frame: "LazyFrame | None" = field(default=None, repr=False, compare=False)
    relation: SqlRelation | None = None
    _session: object | None = field(default=None, repr=False, compare=False)
    _native_plan: NativePlanState = field(default_factory=NativePlanState, init=False, repr=False, compare=False)
    table_snapshot: tuple[tuple[str, object], ...] = ()

    @property
    def schema_map(self) -> dict[str, str]:
        """Return the optional declared schema as a dict."""

        return dict(self.schema)

    def to_summary(self) -> str:
        """Return a deterministic source summary for CLI explain/estimate calls."""

        if self.relation is not None:
            return "sql(statement)"
        source_method = self.source_format.replace("-", "_")
        return f"read_{source_method}({self.uri})"


@dataclass(frozen=True, slots=True)
class WorkflowOperation:
    """A lazy query-builder operation."""

    kind: str
    values: tuple[str, ...]
    source_bindings: tuple[WorkflowSource, ...] = ()
    right_statement: str | None = None
    projection_sql: tuple[str, ...] | None = None
    resource_limits: ExecutionResourceLimits | None = None
    right_frame: "LazyFrame | None" = field(default=None, repr=False, compare=False)
    grouping_clause: str | None = None
    batch_function: object | None = field(default=None, repr=False)
    _declaration: tuple[_deferred.Scalar, ...] | tuple[_reductions.Measure, ...] = field(
        default=(), init=False, repr=False, compare=False,
    )

    def to_summary(self) -> str:
        """Return a deterministic operation summary."""

        if self.kind == "filter":
            return f"filter({self.values[0]})"
        if self.kind == "having":
            return f"having({self.values[0]})"
        if self.kind == "group_by" and self.grouping_clause is not None:
            return f"group_by({self.grouping_clause})"
        if self.kind == "select":
            return f"select({','.join(self.values)})"
        if self.kind == "limit":
            limit_parts = _limit_operation_parts(self.values)
            if limit_parts is None:
                return f"limit({','.join(self.values)})"
            count, offset = limit_parts
            if offset != "0":
                return f"limit({count}, offset={offset})"
            return f"limit({count})"
        return f"{self.kind}({','.join(self.values)})"


@dataclass(frozen=True, slots=True)
class WorkflowPlanTransform:
    """Caller-declared plan transform accepted by `LazyFrame.pipe(...)`.

    This is a plan-construction helper, not a data UDF. The callable receives a
    `LazyFrame` and must return a `LazyFrame`; terminal execution still goes
    through ShardLoom's normal no-fallback Vortex-prepared/native routes.
    """

    name: str
    function: object

    def apply(self, frame: "LazyFrame", *args: object, **kwargs: object) -> object:
        """Apply the caller-owned transform to a lazy ShardLoom plan."""

        result = self.function(frame, *args, **kwargs)  # type: ignore[misc]
        if isinstance(result, LazyFrame) and result.client is not frame.client:
            raise ValueError("plan transform returned a DataFrame from another context")
        return result


@dataclass(frozen=True, slots=True)
class WorkflowColumnTransform:
    """Caller-declared column transform accepted by scoped map/applymap/transform paths."""

    items: tuple[tuple[str, object], ...]


@dataclass(frozen=True, slots=True)
class WorkflowRowTransform:
    """Caller-declared row transform accepted by scoped map_rows paths."""

    items: tuple[tuple[str, object], ...]


@dataclass(frozen=True, slots=True)
class PredicateExpression:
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
        f"({left.sql} {token} {_predicate_sql(right)})", _predicate_sources(left, right),
        resource_limits=_predicate_limits(left, right),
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


@dataclass(frozen=True, slots=True)
class WindowExpression:
    """A SQL window declaration submitted to the shared native engine."""

    sql: str
    source_bindings: tuple[WorkflowSource, ...] = ()
    resource_limits: ExecutionResourceLimits | None = None

    def __str__(self) -> str:
        return self.sql

    def alias(self, name: str) -> "WindowExpression":
        return WindowExpression(f"{self.sql} AS {_normalize_output_column_name(name)}",
            self.source_bindings, self.resource_limits)


@dataclass(frozen=True, slots=True)
class IntervalLiteral:
    """A scoped ANSI interval literal for admitted temporal helper functions."""

    value: int
    unit: str

    def __post_init__(self) -> None:
        interval_value = _normalize_interval_integer(self.value)
        unit = _normalize_interval_unit(self.unit)
        multiplier = _INTERVAL_SECOND_MULTIPLIERS[unit]
        if builtins.abs(interval_value * multiplier) > MAX_TIMESTAMP_ARITHMETIC_SECONDS:
            raise ValueError(
                "interval literal admits absolute values within the scoped temporal arithmetic bound"
            )
        object.__setattr__(self, "value", interval_value)
        object.__setattr__(self, "unit", unit)

    @property
    def sql(self) -> str:
        """Return the SQL rendering accepted by ShardLoom temporal helpers."""

        return f"INTERVAL '{self.value}' {self.unit}"

    def __str__(self) -> str:
        return self.sql


@dataclass(frozen=True, slots=True)
class ComplexProjectionExpression:
    """A scoped ARRAY or STRUCT projection expression for local-source rows."""

    sql: str

    def __str__(self) -> str:
        return self.sql


@dataclass(frozen=True, slots=True)
class ColumnExpression:
    """A scoped column expression for Python query-builder predicates."""

    sql: str
    source_bindings: tuple[WorkflowSource, ...] = ()
    resource_limits: ExecutionResourceLimits | None = None
    _declaration: _deferred.Scalar | None = field(default=None, init=False, repr=False, compare=False)
    _measure: _reductions.Measure | None = field(default=None, init=False, repr=False, compare=False)
    _cast_target: str = field(default="", init=False, repr=False, compare=False)

    def __str__(self) -> str:
        return self.sql

    def alias(self, name: str) -> "ColumnExpression":
        """Name a native projection without evaluating the expression."""
        return _aliased_column(self, name)

    def over(self, specification) -> WindowExpression:
        """Apply an immutable WindowSpec through the shared native binder."""
        from ._window import WindowSpec
        if not isinstance(specification, WindowSpec):
            raise TypeError("over() requires a WindowSpec")
        return WindowExpression(f"{self.sql} OVER ({specification.sql})",
            _predicate_sources(self, specification), _predicate_limits(self, specification))

    def forward_fill(self) -> "ColumnExpression":
        """Declare native forward filling for use with :meth:`over`."""
        return ColumnExpression(
            f"FORWARD_FILL({self.sql})", self.source_bindings,
            resource_limits=self.resource_limits,
        )

    def backward_fill(self) -> "ColumnExpression":
        """Declare native backward filling for use with :meth:`over`."""
        return ColumnExpression(
            f"BACKWARD_FILL({self.sql})", self.source_bindings,
            resource_limits=self.resource_limits,
        )

    def interpolate_linear(self) -> "ColumnExpression":
        """Declare native linear interpolation for use with :meth:`over`."""
        return ColumnExpression(
            f"INTERPOLATE_LINEAR({self.sql})", self.source_bindings,
            resource_limits=self.resource_limits,
        )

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
            _predicate_sources(self, rhs), resource_limits=_predicate_limits(self, rhs),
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
            _predicate_sources(self, predicate),
            resource_limits=_predicate_limits(self, predicate),
        )
        from . import _reductions
        return _reductions.filtered(result, self._measure, predicate)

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
            f"{self.sql} {operator} {rhs}", _predicate_sources(self, value),
            resource_limits=_predicate_limits(self, value),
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
            _predicate_sources(self, value),
            resource_limits=_predicate_limits(self, value),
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
            _predicate_sources(self, value),
            resource_limits=_predicate_limits(self, value),
        )

    def is_not_distinct_from(self, value: object) -> PredicateExpression:
        """Return a scoped SQL `IS NOT DISTINCT FROM` null-safe comparison."""

        return PredicateExpression(
            f"{self.sql} IS NOT DISTINCT FROM {self._comparison_rhs(value, nullable=True)}",
            _predicate_sources(self, value),
            resource_limits=_predicate_limits(self, value),
        )

    def _comparison_rhs(self, value: object, *, nullable: bool = False) -> str:
        return (
            _parenthesize_numeric_operand(value.sql)
            if isinstance(value, ColumnExpression)
            else self._comparison_literal(value, nullable=nullable)
        )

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

    def like(self, pattern: object, *, escape: object | None = None) -> PredicateExpression:
        """Return a scoped SQL LIKE predicate.

        The runtime admits scoped UTF-8 SQL LIKE patterns with `%` and `_`
        wildcards and optional single-character ESCAPE clauses. Locale-aware
        collation and case-folding semantics remain outside this helper's claim
        boundary.
        """

        return PredicateExpression(
            f"{self.sql} LIKE {_sql_string_literal(pattern)}{_like_escape_clause(escape)}",
            self.source_bindings,
            resource_limits=self.resource_limits,
        )

    def not_like(self, pattern: object, *, escape: object | None = None) -> PredicateExpression:
        """Return a scoped SQL NOT LIKE predicate."""

        return PredicateExpression(
            f"{self.sql} NOT LIKE {_sql_string_literal(pattern)}{_like_escape_clause(escape)}",
            self.source_bindings,
            resource_limits=self.resource_limits,
        )

    def rlike(self, pattern: object) -> PredicateExpression:
        """Return a scoped UTF-8 regex predicate lowered to SQL `RLIKE`."""

        return PredicateExpression(f"{self.sql} RLIKE {_sql_string_literal(pattern)}", self.source_bindings, resource_limits=self.resource_limits)

    def not_rlike(self, pattern: object) -> PredicateExpression:
        """Return a scoped UTF-8 regex negation lowered to SQL `NOT RLIKE`."""

        return PredicateExpression(f"{self.sql} NOT RLIKE {_sql_string_literal(pattern)}", self.source_bindings, resource_limits=self.resource_limits)

    def regex(self, pattern: object) -> PredicateExpression:
        """Return a scoped UTF-8 regex predicate."""

        return self.rlike(pattern)

    def not_regex(self, pattern: object) -> PredicateExpression:
        """Return a scoped UTF-8 regex negation."""

        return self.not_rlike(pattern)

    def matches(self, pattern: object) -> PredicateExpression:
        """Return a scoped UTF-8 regex predicate."""

        return self.rlike(pattern)

    def not_matches(self, pattern: object) -> PredicateExpression:
        """Return a scoped UTF-8 regex negation."""

        return self.not_rlike(pattern)

    def contains(self, needle: object) -> PredicateExpression:
        """Return a scoped substring predicate lowered to `LIKE '%needle%'`."""

        value = _like_needle("contains needle", needle)
        return self.like(f"%{value}%")

    def not_contains(self, needle: object) -> PredicateExpression:
        """Return a scoped substring negation lowered to `NOT LIKE '%needle%'`."""

        value = _like_needle("not_contains needle", needle)
        return self.not_like(f"%{value}%")

    def startswith(self, prefix: object) -> PredicateExpression:
        """Return a scoped prefix predicate lowered to `LIKE 'prefix%'`."""

        value = _like_needle("startswith prefix", prefix)
        return self.like(f"{value}%")

    def not_startswith(self, prefix: object) -> PredicateExpression:
        """Return a scoped prefix negation lowered to `NOT LIKE 'prefix%'`."""

        value = _like_needle("not_startswith prefix", prefix)
        return self.not_like(f"{value}%")

    def endswith(self, suffix: object) -> PredicateExpression:
        """Return a scoped suffix predicate lowered to `LIKE '%suffix'`."""

        value = _like_needle("endswith suffix", suffix)
        return self.like(f"%{value}")

    def not_endswith(self, suffix: object) -> PredicateExpression:
        """Return a scoped suffix negation lowered to `NOT LIKE '%suffix'`."""

        value = _like_needle("not_endswith suffix", suffix)
        return self.not_like(f"%{value}")

    def lower(self) -> "ColumnExpression":
        """Return a scoped `LOWER(column)` UTF-8 transform expression."""

        return self._unary_call("LOWER", ColumnExpression)

    def upper(self) -> "ColumnExpression":
        """Return a scoped `UPPER(column)` UTF-8 transform expression."""

        return self._unary_call("UPPER", ColumnExpression)

    def trim(self) -> "ColumnExpression":
        """Return a scoped `TRIM(column)` UTF-8 transform expression."""

        return self._unary_call("TRIM", ColumnExpression)

    def url_domain(self) -> "ColumnExpression":
        """Return the native URL-domain extraction expression for this column."""

        return self._unary_call("URL_DOMAIN", ColumnExpression)

    def regex_domain(self) -> "ColumnExpression":
        """Apply the fixed HTTP(S) domain-replacement contract, not arbitrary regex."""

        return self._unary_call("REGEX_DOMAIN", ColumnExpression)

    def length(self) -> "ColumnExpression":
        """Return a scoped `LENGTH(column)` UTF-8 length expression."""

        return self._unary_call("LENGTH", ColumnExpression)

    def concat(self, *parts: object) -> "ColumnExpression":
        """Return a scoped `CONCAT(column-or-string-literal, ...)` expression."""

        return concat(self, *parts)

    def substr(self, start: object, length: object) -> "ColumnExpression":
        """Return a scoped 1-based `SUBSTR(column, start, length)` expression."""

        column = self.sql
        normalized_start = _normalize_substring_bound("substring start", start, minimum=1)
        normalized_length = _normalize_substring_bound(
            "substring length", length, minimum=0
        )
        return ColumnExpression(
            f"SUBSTR({column}, {normalized_start}, {normalized_length})",
            self.source_bindings,
            resource_limits=self.resource_limits,
        )

    def substring(self, start: object, length: object) -> "ColumnExpression":
        """Alias for `substr(...)`."""

        return self.substr(start, length)

    def left(self, count: object) -> "ColumnExpression":
        """Return a scoped `LEFT(column, count)` UTF-8 expression."""

        column = self.sql
        normalized_count = _normalize_substring_bound("left count", count, minimum=0)
        return ColumnExpression(f"LEFT({column}, {normalized_count})", self.source_bindings, resource_limits=self.resource_limits)

    def right(self, count: object) -> "ColumnExpression":
        """Return a scoped `RIGHT(column, count)` UTF-8 expression."""

        column = self.sql
        normalized_count = _normalize_substring_bound("right count", count, minimum=0)
        return ColumnExpression(f"RIGHT({column}, {normalized_count})", self.source_bindings, resource_limits=self.resource_limits)

    def replace(self, needle: object, replacement: object) -> "ColumnExpression":
        """Return a scoped `REPLACE(column, needle, replacement)` expression."""

        column = self.sql
        needle_literal = _sql_string_function_literal(
            "replace search literal", needle, allow_empty=False
        )
        replacement_literal = _sql_string_function_literal(
            "replace replacement literal", replacement, allow_empty=True
        )
        return ColumnExpression(
            f"REPLACE({column}, {needle_literal}, {replacement_literal})",
            self.source_bindings,
            resource_limits=self.resource_limits,
        )

    def unhex(self) -> "ColumnExpression":
        """Return a scoped `UNHEX(<utf8-expression>)` binary helper expression."""

        return self._unary_call("UNHEX", ColumnExpression)

    def from_base64(self) -> "ColumnExpression":
        """Return a scoped `FROM_BASE64(<utf8-expression>)` binary helper expression."""

        return self._unary_call("FROM_BASE64", ColumnExpression)

    def byte_length(self) -> "ColumnExpression":
        """Return a scoped `BYTE_LENGTH(<binary-expression>)` byte-count expression."""

        return self._unary_call("BYTE_LENGTH", ColumnExpression)

    def fill_null(self, value: object) -> "ColumnExpression":
        """Return a `COALESCE` expression with a scalar value or expression."""

        return ColumnExpression(
            f"COALESCE({self.sql}, {_sql_case_branch(value)})",
            _predicate_sources(self, value),
            resource_limits=_predicate_limits(self, value),
        )

    def null_if(self, value: object) -> "ColumnExpression":
        """Return a scoped `NULLIF(column, literal)` null-cleanup expression."""

        return ColumnExpression(
            f"NULLIF({self.sql}, {_sql_case_branch(value)})",
            _predicate_sources(self, value),
            resource_limits=_predicate_limits(self, value),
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

    def isin_source(
        self,
        source: object,
        column: object,
        *,
        source_alias: object | None = None,
        where: object | None = None,
        group_by: object | None = None,
        having: object | None = None,
        order_by: object | None = None,
        descending: bool = False,
        limit: int | None = None,
    ) -> PredicateExpression:
        """Return a scoped bounded local-source IN-subquery predicate."""

        from ._subquery_predicates import _sql_in_subquery_source, _sql_in_subquery_tail
        source_column = _normalize_expression_column(column)
        source_ref = _sql_in_subquery_source(source, source_alias=source_alias)
        tail = _sql_in_subquery_tail(
            where=where,
            group_by=group_by,
            having=having,
            order_by=order_by,
            descending=descending,
            limit=limit,
        )
        return PredicateExpression(
            f"{self.sql} IN (SELECT {source_column} FROM {source_ref}{tail})",
            _predicate_sources(self, source, where, having),
            resource_limits=_predicate_limits(self, source, where, having),
        )

    def any_source(
        self,
        comparison: object,
        source: object,
        column: object,
        *,
        source_alias: object | None = None,
        where: object | None = None,
        group_by: object | None = None,
        having: object | None = None,
        order_by: object | None = None,
        descending: bool = False,
        limit: int | None = None,
    ) -> PredicateExpression:
        """Return a scoped bounded local-source `ANY (SELECT ...)` predicate."""

        from ._subquery_predicates import _quantified_source_predicate
        predicate = _quantified_source_predicate(
            self.sql,
            comparison,
            "ANY",
            source,
            column,
            source_alias=source_alias,
            where=where,
            group_by=group_by,
            having=having,
            order_by=order_by,
            descending=descending,
            limit=limit,
        )
        return PredicateExpression(predicate.sql, _predicate_sources(self, predicate), resource_limits=_predicate_limits(self, predicate))

    def all_source(
        self,
        comparison: object,
        source: object,
        column: object,
        *,
        source_alias: object | None = None,
        where: object | None = None,
        group_by: object | None = None,
        having: object | None = None,
        order_by: object | None = None,
        descending: bool = False,
        limit: int | None = None,
    ) -> PredicateExpression:
        """Return a scoped bounded local-source `ALL (SELECT ...)` predicate."""

        from ._subquery_predicates import _quantified_source_predicate
        predicate = _quantified_source_predicate(
            self.sql,
            comparison,
            "ALL",
            source,
            column,
            source_alias=source_alias,
            where=where,
            group_by=group_by,
            having=having,
            order_by=order_by,
            descending=descending,
            limit=limit,
        )
        return PredicateExpression(predicate.sql, _predicate_sources(self, predicate), resource_limits=_predicate_limits(self, predicate))

    def not_in(self, *values: object) -> PredicateExpression:
        """Return a scoped bounded `NOT IN (...)` predicate."""

        return self._membership("NOT IN", values)

    def not_in_source(
        self,
        source: object,
        column: object,
        *,
        source_alias: object | None = None,
        where: object | None = None,
        group_by: object | None = None,
        having: object | None = None,
        order_by: object | None = None,
        descending: bool = False,
        limit: int | None = None,
    ) -> PredicateExpression:
        """Return a scoped bounded local-source NOT IN-subquery predicate."""

        from ._subquery_predicates import _sql_in_subquery_source, _sql_in_subquery_tail
        source_column = _normalize_expression_column(column)
        source_ref = _sql_in_subquery_source(source, source_alias=source_alias)
        tail = _sql_in_subquery_tail(
            where=where,
            group_by=group_by,
            having=having,
            order_by=order_by,
            descending=descending,
            limit=limit,
        )
        return PredicateExpression(
            f"{self.sql} NOT IN (SELECT {source_column} FROM {source_ref}{tail})",
            _predicate_sources(self, source, where, having),
            resource_limits=_predicate_limits(self, source, where, having),
        )

    def between(self, lower: object, upper: object) -> PredicateExpression:
        """Return a scoped inclusive range predicate.

        The expression lowers to an admitted `>=` / `<=` predicate pair so the
        CLI remains responsible for runtime admission, evidence, and blockers.
        """

        return PredicateExpression(
            f"({self.sql} >= {self._comparison_literal(lower)} AND {self.sql} <= {self._comparison_literal(upper)})",
            _predicate_sources(self, lower, upper),
            resource_limits=_predicate_limits(self, lower, upper),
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

    def date_add_days(self, days: object) -> "ColumnExpression":
        """Return a scoped typed-date day-add expression; native admission checks its domain."""

        normalized_days = _normalize_date_arithmetic_days(days)
        return ColumnExpression(f"DATE_ADD_DAYS({self.sql}, {normalized_days})", _predicate_sources(self, days), resource_limits=_predicate_limits(self, days))

    def date_sub_days(self, days: object) -> "ColumnExpression":
        """Return a scoped typed-date day-subtract expression; native admission checks its domain."""

        normalized_days = _normalize_date_arithmetic_days(days)
        return ColumnExpression(f"DATE_SUB_DAYS({self.sql}, {normalized_days})", _predicate_sources(self, days), resource_limits=_predicate_limits(self, days))

    def timestamp_add_seconds(self, seconds: object) -> "ColumnExpression":
        """Return a scoped typed-timestamp second-add expression; native admission checks its domain."""

        normalized_seconds = _normalize_timestamp_arithmetic_seconds(seconds)
        return ColumnExpression(
            f"TIMESTAMP_ADD_SECONDS({self.sql}, {normalized_seconds})", _predicate_sources(self, seconds),
            resource_limits=_predicate_limits(self, seconds),
        )

    def timestamp_sub_seconds(self, seconds: object) -> "ColumnExpression":
        """Return a scoped typed-timestamp second-subtract expression; native admission checks its domain."""

        normalized_seconds = _normalize_timestamp_arithmetic_seconds(seconds)
        return ColumnExpression(
            f"TIMESTAMP_SUB_SECONDS({self.sql}, {normalized_seconds})", _predicate_sources(self, seconds),
            resource_limits=_predicate_limits(self, seconds),
        )

    def date_diff_days(self, other: object) -> "ColumnExpression":
        """Return a scoped typed-date day-difference expression."""

        return ColumnExpression(
            f"DATE_DIFF_DAYS({self.sql}, {_sql_temporal_difference_arg(other, 'date32')})",
            _predicate_sources(self, other),
            resource_limits=_predicate_limits(self, other),
        )

    def timestamp_diff_seconds(self, other: object) -> "ColumnExpression":
        """Return a scoped typed-timestamp second-difference expression."""

        return ColumnExpression(
            f"TIMESTAMP_DIFF_SECONDS({self.sql}, {_sql_temporal_difference_arg(other, 'timestamp_micros')})",
            _predicate_sources(self, other),
            resource_limits=_predicate_limits(self, other),
        )

    def date_year(self) -> "ColumnExpression":
        """Return a scoped typed-date year-extract expression for predicates."""

        return ColumnExpression(f"DATE_YEAR({self.sql})", self.source_bindings, resource_limits=self.resource_limits)

    def date_month(self) -> "ColumnExpression":
        """Return a scoped typed-date month-extract expression for predicates."""

        return ColumnExpression(f"DATE_MONTH({self.sql})", self.source_bindings, resource_limits=self.resource_limits)

    def date_day(self) -> "ColumnExpression":
        """Return a scoped typed-date day-of-month extract expression for predicates."""

        return ColumnExpression(f"DATE_DAY({self.sql})", self.source_bindings, resource_limits=self.resource_limits)

    def timestamp_year(self) -> "ColumnExpression":
        """Return a scoped typed-timestamp year-extract expression for predicates."""

        return ColumnExpression(f"TIMESTAMP_YEAR({self.sql})", self.source_bindings, resource_limits=self.resource_limits)

    def timestamp_month(self) -> "ColumnExpression":
        """Return a scoped typed-timestamp month-extract expression for predicates."""

        return ColumnExpression(f"TIMESTAMP_MONTH({self.sql})", self.source_bindings, resource_limits=self.resource_limits)

    def timestamp_day(self) -> "ColumnExpression":
        """Return a scoped typed-timestamp day-of-month extract expression for predicates."""

        return ColumnExpression(f"TIMESTAMP_DAY({self.sql})", self.source_bindings, resource_limits=self.resource_limits)

    def timestamp_hour(self) -> "ColumnExpression":
        """Return a scoped typed-timestamp hour extract expression for predicates."""

        return ColumnExpression(f"TIMESTAMP_HOUR({self.sql})", self.source_bindings, resource_limits=self.resource_limits)

    def timestamp_minute(self) -> "ColumnExpression":
        """Return a scoped typed-timestamp minute extract expression for predicates."""

        return ColumnExpression(f"TIMESTAMP_MINUTE({self.sql})", self.source_bindings, resource_limits=self.resource_limits)

    def extract_minute(self) -> "ColumnExpression":
        """Extract a minute from integer epoch seconds or timestamp text.

        TimestampMicros values should use :meth:`timestamp_minute`.
        """

        return ColumnExpression(f"EXTRACT_MINUTE({self.sql})", self.source_bindings, resource_limits=self.resource_limits)

    def date_trunc_minute(self) -> "ColumnExpression":
        """Truncate integer epoch seconds or timestamp text to the minute."""

        return ColumnExpression(f"DATE_TRUNC_MINUTE({self.sql})", self.source_bindings, resource_limits=self.resource_limits)

    def timestamp_second(self) -> "ColumnExpression":
        """Return a scoped typed-timestamp second extract expression for predicates."""

        return ColumnExpression(f"TIMESTAMP_SECOND({self.sql})", self.source_bindings, resource_limits=self.resource_limits)

    def temporal_extract(self, part: str) -> "ColumnExpression":
        """Declare extraction of a literal calendar part; native admission validates support."""

        return self._temporal_call("temporal_extract", _temporal_control_literal("part", part))

    def temporal_trunc(self, part: str, *, ambiguity: str = "reject") -> "ColumnExpression":
        """Declare truncation to a calendar part with an explicit ambiguity policy."""

        return self._temporal_call(
            "temporal_trunc", _temporal_control_literal("part", part),
            _temporal_control_literal("ambiguity", ambiguity),
        )

    def temporal_bucket(
        self, every: int, unit: str, *, origin: int | None = None,
        month_end: str = "reject", ambiguity: str = "reject",
    ) -> "ColumnExpression":
        """Declare an anchored bucket; all calendar and tick arithmetic is native.

        Units are s, ms, us, ns, calendar_days or calendar_months. Origin is
        exact source-domain ticks; None uses epoch zero for elapsed grids or
        local 1970-01-01 midnight for calendar grids. Calendar policies reject
        ambiguous times and missing month-end dates unless explicitly changed.
        """

        if isinstance(every, bool) or not isinstance(every, int) or every <= 0:
            raise ValueError("temporal bucket spacing requires a positive integer")
        if origin is not None and (isinstance(origin, bool) or not isinstance(origin, int)):
            raise TypeError("temporal bucket origin requires integer ticks or None")
        return self._temporal_call(
            "temporal_bucket", str(every), _temporal_control_literal("unit", unit),
            "NULL" if origin is None else str(origin),
            _temporal_control_literal("month_end", month_end),
            _temporal_control_literal("ambiguity", ambiguity),
        )

    def calendar_add_days(self, days: object, *, ambiguity: str = "reject") -> "ColumnExpression":
        """Declare local calendar-day arithmetic with explicit ambiguity policy."""

        return self._temporal_call(
            "calendar_add_days", _temporal_value_sql(days),
            _temporal_control_literal("ambiguity", ambiguity), sources=(days,),
        )

    def calendar_add_months(
        self, months: object, *, month_end: str = "reject", ambiguity: str = "reject"
    ) -> "ColumnExpression":
        """Declare calendar-month arithmetic with explicit month-end and ambiguity policies."""

        return self._temporal_call(
            "calendar_add_months", _temporal_value_sql(months),
            _temporal_control_literal("month_end", month_end),
            _temporal_control_literal("ambiguity", ambiguity), sources=(months,),
        )

    def temporal_add_duration(self, other: object) -> "ColumnExpression":
        """Declare typed temporal addition by a fixed duration."""

        return self._temporal_call("temporal_add_duration", _temporal_value_sql(other), sources=(other,))

    def temporal_sub_duration(self, other: object) -> "ColumnExpression":
        """Declare typed temporal subtraction by a fixed duration."""

        return self._temporal_call("temporal_sub_duration", _temporal_value_sql(other), sources=(other,))

    def timestamp_difference(self, other: object) -> "ColumnExpression":
        """Declare a typed difference between timestamps."""

        return self._temporal_call("timestamp_difference", _temporal_value_sql(other), sources=(other,))

    def timestamp_assign_timezone(
        self, timezone: str, *, ambiguity: str = "reject"
    ) -> "ColumnExpression":
        """Declare timezone assignment with explicit ambiguity policy."""

        return self._temporal_call(
            "timestamp_assign_timezone", _temporal_control_literal("timezone", timezone),
            _temporal_control_literal("ambiguity", ambiguity),
        )

    def timestamp_convert_timezone(self, timezone: str) -> "ColumnExpression":
        """Change a zoned instant's presentation zone while preserving its ticks."""

        return self._temporal_call(
            "timestamp_convert_timezone", _temporal_control_literal("timezone", timezone)
        )

    def timestamp_remove_timezone(self) -> "ColumnExpression":
        """Remove a timestamp's zone while preserving its local civil fields."""

        return self._temporal_call("timestamp_remove_timezone")

    def _temporal_call(
        self, name: str, *arguments: str, sources: tuple[object, ...] = ()
    ) -> "ColumnExpression":
        sql = f"{name.upper()}({', '.join((self.sql, *arguments))})"
        values = (self, *sources)
        return ColumnExpression(sql, _predicate_sources(*values), resource_limits=_predicate_limits(*values))


@dataclass(frozen=True, slots=True)
class WorkflowCertificationReport:
    """Report-only certificate surfaces for a lazy workflow."""

    workflow: "LazyFrame"
    execution_certificate_plan: OutputEnvelope
    native_io_envelope_plan: OutputEnvelope
    certification_capabilities: OutputEnvelope

    @property
    def envelopes(self) -> tuple[OutputEnvelope, ...]:
        """Return all certificate-related envelopes."""

        return (
            self.execution_certificate_plan,
            self.native_io_envelope_plan,
            self.certification_capabilities,
        )

    @property
    def fallback_attempted(self) -> bool:
        """Whether any certificate surface attempted fallback execution."""

        return any(envelope.fallback.attempted for envelope in self.envelopes)

    @property
    def diagnostics(self) -> tuple[Diagnostic, ...]:
        """Return certificate and capability diagnostics."""

        return tuple(
            diagnostic
            for envelope in self.envelopes
            for diagnostic in envelope.diagnostics
        )


@dataclass(frozen=True, slots=True)
class UnsupportedWorkflowReport:
    """Aggregated diagnostics for report-only lazy workflow inspection."""

    workflow: "LazyFrame"
    input_plan: OutputEnvelope
    explain: OutputEnvelope
    estimate: OutputEnvelope
    certification: WorkflowCertificationReport

    @property
    def envelopes(self) -> tuple[OutputEnvelope, ...]:
        """Return all envelopes collected for the report."""

        return (
            self.input_plan,
            self.explain,
            self.estimate,
            *self.certification.envelopes,
        )

    @property
    def diagnostics(self) -> tuple[Diagnostic, ...]:
        """Return all diagnostics across the collected envelopes."""

        return tuple(
            diagnostic
            for envelope in self.envelopes
            for diagnostic in envelope.diagnostics
        )

    @property
    def fallback_attempted(self) -> bool:
        """Whether any inspected surface attempted fallback execution."""

        return any(envelope.fallback.attempted for envelope in self.envelopes)

    @property
    def unsupported_reasons(self) -> tuple[str, ...]:
        """Return stable unsupported diagnostic reasons/messages."""

        reasons: list[str] = []
        for diagnostic in self.diagnostics:
            if diagnostic.reason:
                reasons.append(diagnostic.reason)
            elif diagnostic.message:
                reasons.append(diagnostic.message)
        return tuple(dict.fromkeys(reasons))

    @property
    def materialization_boundaries(self) -> tuple[str, ...]:
        """Return materialization-related fields from collected envelopes."""

        boundaries: list[str] = []
        for envelope in self.envelopes:
            for key, value in envelope.field_map.items():
                if "materialization" in key and value not in {"", "false", "none"}:
                    boundaries.append(f"{envelope.command}:{key}={value}")
        return tuple(dict.fromkeys(boundaries))


@dataclass(frozen=True, slots=True)
class UnsupportedWorkflowOperationReport:
    """Report-only unsupported diagnostic for a single workflow affordance."""

    workflow: "LazyFrame"
    operation: str
    envelope: OutputEnvelope

    @property
    def blocker_id(self) -> str | None:
        """Return the stable blocker ID for this unsupported workflow method."""

        return self.envelope.field("blocker_id")

    @property
    def required_evidence(self) -> tuple[str, ...]:
        """Return evidence required before the operation can be certified."""

        value = self.envelope.field("required_evidence", "") or ""
        return tuple(part.strip() for part in value.split(",") if part.strip())

    @property
    def suggested_next_action(self) -> str | None:
        """Return the deterministic next action surfaced by the CLI."""

        return self.envelope.field("suggested_next_action")

    @property
    def fallback_attempted(self) -> bool:
        """Whether the unsupported-report path attempted fallback execution."""

        return (
            self.envelope.fallback.attempted
            or self.envelope.field_bool("fallback_attempted", False) is True
        )

    @property
    def external_engine_invoked(self) -> bool:
        """Whether the unsupported-report path invoked an external engine."""

        return self.envelope.field_bool("external_engine_invoked", False) is True

    @property
    def runtime_execution(self) -> bool:
        """Whether runtime execution occurred while building this report."""

        return self.envelope.field_bool("runtime_execution", False) is True

    @property
    def data_read(self) -> bool:
        """Whether data was read while building this report."""

        return self.envelope.field_bool("data_read", False) is True

    @property
    def write_io(self) -> bool:
        """Whether write I/O occurred while building this report."""

        return self.envelope.field_bool("write_io", False) is True

    @property
    def evidence_summary(self) -> EvidenceSummary:
        """Return the compact evidence summary for this unsupported diagnostic."""

        return self.envelope.evidence_summary

    @property
    def activation_summary(self) -> RuntimeActivationSummary:
        """Return compact runtime activation evidence for this unsupported diagnostic."""

        return self.envelope.activation_summary

    @property
    def claim_summary(self) -> ClaimSummary:
        """Return the compact claim summary for this unsupported diagnostic."""

        return self.envelope.claim_summary


@dataclass(frozen=True, slots=True)
class Result:
    """Completed data and its existing native owner, or a completed write receipt.

    Collection does not export Python rows. ``to_rows`` and the optional
    integration conversions are explicit allocation boundaries and never rerun
    the query. Process results retain their delivered typed payload instead.
    """

    workflow: "LazyFrame"
    operation: str
    envelope: OutputEnvelope

    @property
    def schema(self) -> tuple[tuple[str, ResultType], ...]:
        """Ordered exact result types; available for empty collected results too."""
        return self.result_schema

    @property
    def details(self) -> OutputEnvelope:
        """Typed execution details, validation reports and diagnostics from this call."""
        return self.envelope

    def to_rows(self) -> tuple[Mapping[str, Any], ...]:
        """Explicitly allocate exact logical Python values for the complete result.

        Python objects occupy caller memory outside the engine's retained
        allocation. Use ``iter_batches`` on a plan for incremental delivery.
        """
        return self.python_objects

    @property
    def native_result(self) -> object | None:
        """Return the retained in-process owner, when this execution has one."""

        return self.envelope._native_result

    @property
    def result_jsonl(self) -> str:
        """Return complete bounded rows when this execution includes a row payload."""

        if self.native_result is not None or self.envelope.field("result_values_json") is not None:
            return "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in self.result_rows)
        return _required_field(self.envelope, "result_jsonl", allow_empty=True)

    @property
    def result_rows(self) -> tuple[Mapping[str, Any], ...]:
        """Decode this execution's rows without reading or executing its source again."""

        if self.native_result is not None:
            return tuple(self.native_result.row_export(wire_values=True)[0])
        values = self.envelope.field("result_values_json")
        if values is None:
            return _jsonl_object_rows(self.result_jsonl, field_name="result_jsonl")
        try:
            rows = json.loads(values)
        except ValueError as error:
            raise ShardLoomProtocolError("invalid native result_values_json") from error
        if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
            raise ShardLoomProtocolError("native result_values_json requires an array of row objects")
        return tuple(rows)

    @property
    def result_schema(self) -> tuple[tuple[str, ResultType], ...]:
        """Return the ordered schema delivered by this native execution."""

        if self.native_result is not None:
            return schema_fields(self.native_result.schema_json, "vortex.dtype.serde.v1")
        return schema_fields(_required_field(self.envelope, "result_schema_json"),
                             _required_field(self.envelope, "result_schema_format"))

    @property
    def result_columns(self) -> tuple[str, ...]:
        """Return actual output names even when no rows were produced."""

        return tuple(name for name, _ in self.result_schema)

    @property
    def python_objects(self) -> tuple[Mapping[str, Any], ...]:
        """Restore logical binary, decimal and temporal values at this boundary."""

        if self.native_result is not None:
            return tuple(self.native_result.row_export()[0])
        return tuple(python_rows(self.result_rows, self.result_schema))

    @property
    def observations(self) -> Mapping[str, Mapping[str, Any]]:
        """Complete typed metrics from this action, without another input pass.

        Failed or cancelled actions expose no complete observations. A write
        exposes them only after publication; use its receipt for output status.
        """
        if self.envelope.status != "success" or not self.envelope.field_bool(
            "relational_observation_data_completed", False
        ):
            return {}
        count = self.envelope.field_int("relational_observation_count", 0)
        observations = {}
        for index in builtins.range(count):
            prefix = f"relational_observation_{index}"
            name = _required_field(self.envelope, prefix + "_name")
            schema = schema_fields(_required_field(self.envelope, prefix + "_schema_json"), "vortex.dtype.serde.v1")
            rows = _jsonl_object_rows(_required_field(self.envelope, prefix + "_result_jsonl"), field_name=prefix)
            if len(rows) != 1 or name in observations:
                raise ShardLoomProtocolError("observations require unique names and one completed metric row")
            observations[name] = tuple(python_rows(rows, schema))[0]
        return observations

    def to_arrow(self):
        """Export completed data without rerunning its query."""

        import pyarrow
        return _result_to_arrow_table(self, pyarrow)

    def to_pandas(self):
        """Construct the existing exact object-column pandas representation."""

        import pandas
        return _result_to_pandas(self, pandas)

    def to_numpy(self):
        """Construct the existing exact two-dimensional object representation."""

        import numpy
        return _result_to_numpy(self, numpy)

    def __arrow_c_stream__(self, requested_schema=None):
        if self.native_result is not None:
            return self.native_result.__arrow_c_stream__(requested_schema)
        return self.to_arrow().__arrow_c_stream__(requested_schema)

    @property
    def first_result_row(self) -> Mapping[str, Any] | None:
        """Return the first collected row, or None for an empty result."""

        rows = self.result_rows
        return rows[0] if rows else None

    @property
    def is_error(self) -> bool:
        return self.envelope.is_error

    @property
    def has_error_diagnostics(self) -> bool:
        return self.envelope.has_error_diagnostics

    @property
    def diagnostics(self) -> tuple[Diagnostic, ...]:
        return self.envelope.diagnostics

    @property
    def unsupported_reasons(self) -> tuple[str, ...]:
        reasons = tuple(dict.fromkeys(
            diagnostic.reason or diagnostic.message for diagnostic in self.diagnostics
            if diagnostic.reason or diagnostic.message
        ))
        if not reasons and self.is_error and self.envelope.human_text:
            return (self.envelope.human_text,)
        return reasons

    @property
    def output_path(self) -> str | None:
        """Return the primary artifact path reported by the native sink."""

        return self.envelope.field("native_vortex_result_export_path")

    @property
    def output_format(self) -> str | None:
        return self.envelope.field("native_vortex_result_export_format")

    @property
    def rows_written(self) -> int | None:
        return self.envelope.field_int("native_vortex_result_export_rows_written")

    @property
    def output_row_count(self) -> int | None:
        """Return the engine's complete output count when it was reported."""

        return _first_int_field(self.envelope, (
            "output_row_count", "native_vortex_result_export_rows_written",
            "rows_projected", "local_primitive_rows_selected",
        ))

    @property
    def output_sha256(self) -> str | None:
        """Return the native writer's digest when that writer reports one."""

        return self.envelope.field("native_vortex_array_sink_output_sha256")

    @property
    def output_commit_status(self) -> str | None:
        """Report completion only when every declared sink was committed."""

        committed = self.envelope.field_bool("native_vortex_result_export_all_targets_committed")
        if committed is None:
            return None
        return "committed" if committed else "not_committed"

    @property
    def native_io_certificate_status(self) -> str | None:
        return self.envelope.field("local_primitive_native_io_certificate_status")

    @property
    def output_replay_verified(self) -> bool:
        """A recorded row count or successful commit does not establish replay."""

        return self.envelope.field_bool("native_vortex_result_export_replay_verified", False) is True

    @property
    def command(self) -> str:
        """Return the CLI command used for the admitted Vortex primitive."""

        return self.envelope.field("public_workflow_resolved_internal_command") or self.envelope.command

    @property
    def status(self) -> str:
        """Return the CLI command status."""

        return self.envelope.status

    @property
    def mode(self) -> str | None:
        """Return the reported Vortex primitive mode."""

        return self.envelope.field("mode")

    @property
    def primitive(self) -> str | None:
        """Return the reported Vortex primitive name."""

        return self.envelope.field("primitive")

    @property
    def execution(self) -> str | None:
        """Return the reported execution path label."""

        return self.envelope.field("execution")

    @property
    def result_known(self) -> bool:
        """Whether the primitive emitted a known result cardinality."""

        return self.envelope.field_bool("result_known", False) is True or _any_true_field(
            self.envelope,
            (
                "filtered_count_local_execution_result_known",
                "project_local_execution_result_known",
                "filter_project_local_execution_result_known",
                "filter_local_execution_result_known",
            ),
        )

    @property
    def rows_scanned(self) -> int | None:
        """Return the reported local Vortex rows scanned, when present."""

        return _first_int_field(
            self.envelope,
            (
                "local_primitive_rows_scanned",
                "filtered_count_local_execution_rows_scanned",
                "filter_local_execution_rows_scanned",
                "project_local_execution_rows_scanned",
                "filter_project_local_execution_rows_scanned",
            ),
        )

    @property
    def rows_selected(self) -> int | None:
        """Return the reported selected row count, when present."""

        return _first_int_field(
            self.envelope,
            (
                "rows_selected",
                "local_primitive_rows_selected",
                "filtered_count_local_execution_rows_selected",
                "filter_local_execution_rows_selected",
                "filter_project_local_execution_rows_selected",
            ),
        )

    @property
    def rows_projected(self) -> int | None:
        """Return the reported projected row count, when present."""

        return _first_int_field(
            self.envelope,
            (
                "rows_projected",
                "project_local_execution_rows_projected",
                "filter_project_local_execution_rows_projected",
            ),
        )

    @property
    def projected_columns(self) -> tuple[str, ...]:
        """Return projected columns reported by the primitive."""

        value = _first_string_field(
            self.envelope,
            (
                "local_primitive_projected_columns",
                "project_local_execution_projected_columns",
                "filter_project_local_execution_projected_columns",
                "columns",
            ),
        )
        if not value:
            return ()
        return tuple(part.strip() for part in value.split(",") if part.strip())

    @property
    def fallback_attempted(self) -> bool:
        """Whether this primitive path attempted fallback execution."""

        if self.envelope.fallback.attempted:
            return True
        return _any_true_field(
            self.envelope,
            (
                "fallback_attempted",
                "local_primitive_native_io_fallback_attempted",
                "local_primitive_execution_certificate_fallback_attempted",
                "filtered_count_local_execution_fallback_attempted",
                "filter_local_execution_fallback_attempted",
                "project_local_execution_fallback_attempted",
                "filter_project_local_execution_fallback_attempted",
            ),
        )

    @property
    def external_engine_invoked(self) -> bool:
        """Whether this primitive path invoked an external execution engine."""

        return self.envelope.field_bool("external_engine_invoked", False) is True

    @property
    def runtime_execution(self) -> bool:
        """Whether the report represents actual local Vortex runtime execution."""

        return _any_true_field(
            self.envelope,
            (
                "runtime_execution",
                "local_primitive_report_present",
                "filtered_count_local_execution_result_known",
                "project_local_execution_result_known",
                "filter_project_local_execution_result_known",
                "filter_local_execution_result_known",
            ),
        )

    @property
    def data_read(self) -> bool:
        """Whether the primitive read Vortex data."""

        return _any_true_field(
            self.envelope,
            (
                "data_read",
                "data_io_performed",
                "filtered_count_local_execution_data_read",
                "filter_local_execution_data_read",
                "project_local_execution_data_read",
                "filter_project_local_execution_data_read",
            ),
        )

    @property
    def data_decoded(self) -> bool:
        """Whether the primitive reported decoded-data work."""

        return self.envelope.field_bool("data_decoded", False) is True

    @property
    def data_materialized(self) -> bool:
        """Whether the primitive reported materialized-data work."""

        return self.envelope.field_bool("data_materialized", False) is True

    @property
    def write_io(self) -> bool:
        """Whether the primitive wrote data."""

        return self.output_io_performed or self.envelope.field_bool("write_io", False) is True

    @property
    def output_io_performed(self) -> bool:
        """Whether the primitive/export report wrote a local output artifact."""

        return self.envelope.field_bool("output_io_performed", False) is True

    @property
    def claim_gate_status(self) -> str | None:
        """Return the most specific claim gate status reported by the primitive."""

        return _first_string_field(
            self.envelope,
            (
                "filter_project_local_execution_claim_gate_status",
                "filter_local_execution_claim_gate_status",
                "project_local_execution_claim_gate_status",
                "why_claim_gate_status",
                "claim_gate_status",
            ),
        )

    @property
    def evidence_summary(self) -> EvidenceSummary:
        """Return compact evidence from the backing Vortex primitive."""

        return self.envelope.evidence_summary

    @property
    def activation_summary(self) -> RuntimeActivationSummary:
        """Return compact runtime activation evidence for this Vortex workflow."""

        return self.envelope.activation_summary

    @property
    def claim_summary(self) -> ClaimSummary:
        """Return compact claim posture from the backing Vortex primitive."""

        return self.envelope.claim_summary

    @property
    def vortex_ingest_performed(self) -> bool:
        """Whether this execution used the source-preparation path.

        Inspect the preparation details to distinguish newly loaded data from
        reused data; this flag alone does not establish a fresh import.
        """

        return self.envelope.field_bool(
            "public_workflow_preparation_vortex_ingest_performed", False
        ) is True

    @property
    def prepared_vortex_path(self) -> str | None:
        """Return the Vortex file path for prepared source data, when present."""

        return self.envelope.field("public_workflow_local_source_prepared_vortex_path")

    @property
    def source_state_id(self) -> str | None:
        """Return the prepared input SourceState id, when the preparation reported one."""

        return self._preparation_field("source_state_id")

    @property
    def source_state_digest(self) -> str | None:
        """Return the prepared input SourceState digest, when available."""

        return self._preparation_field("source_state_digest")

    @property
    def source_state_contract_schema_version(self) -> str | None:
        """Return the prepared input SourceState contract version, when available."""

        return self._preparation_field("source_state_contract_schema_version")

    @property
    def source_state_read_plan(self) -> str | None:
        """Return the prepared input SourceState read plan, when available."""

        return self._preparation_field("source_state_read_plan")

    @property
    def source_state_projection_pushdown_status(self) -> str | None:
        """Return the prepared input SourceState projection status, when available."""

        return self._preparation_field("source_state_projection_pushdown_status")

    def _preparation_field(self, key: str) -> str | None:
        return self.envelope.field(f"public_workflow_preparation_{key}") or self.envelope.field(key)

    @property
    def parquet_parallel_workers(self) -> int | None:
        """Return bounded worker-pool lanes admitted for Parquet demand, when present."""

        return self.envelope.field_int("native_input_parquet_parallel_workers")

    @property
    def parquet_parallel_range_tasks(self) -> int | None:
        """Return row-group range tasks executed concurrently for Parquet demand, when present."""

        return self.envelope.field_int("native_input_parquet_parallel_range_tasks")

    @property
    def parquet_persistent_aggregate_states(self) -> int | None:
        """Return worker-local persistent aggregate states merged for Parquet demand, when present."""

        return self.envelope.field_int("native_input_parquet_persistent_aggregate_states")

    @property
    def parquet_aggregate_partial_groups_emitted(self) -> int | None:
        """Return worker partial groups emitted before range-order merging, when present."""

        return self.envelope.field_int("native_input_parquet_aggregate_partial_groups_emitted")

    @property
    def parquet_aggregate_partial_groups_merged(self) -> int | None:
        """Return worker partial groups processed during range-order merging, when present."""

        return self.envelope.field_int("native_input_parquet_aggregate_partial_groups_merged")

    @property
    def parquet_aggregate_final_groups(self) -> int | None:
        """Return final groups produced after ordered partial-state merge, when present."""

        return self.envelope.field_int("native_input_parquet_aggregate_final_groups")

    @property
    def parquet_key_filter_rows_decoded(self) -> int | None:
        """Return Stage-1 key/filter rows decoded for early runtime filtering, when present."""

        return self.envelope.field_int("native_input_parquet_key_filter_rows_decoded")

    @property
    def parquet_key_filter_rows_selected(self) -> int | None:
        """Return Stage-1 key/filter surviving rows passed to Stage-2 payload decode, when present."""

        return self.envelope.field_int("native_input_parquet_key_filter_rows_selected")

    @property
    def parquet_payload_rows_decoded(self) -> int | None:
        """Return Stage-2 payload rows decoded after early key filtering, when present."""

        return self.envelope.field_int("native_input_parquet_payload_rows_decoded")

    @property
    def parquet_payload_skipped_row_groups(self) -> int | None:
        """Return row groups whose payload chunks were skipped completely due to zero Stage-1 survivors."""

        return self.envelope.field_int("native_input_parquet_payload_skipped_row_groups")

    @property
    def source_workers(self) -> int | None:
        """Return native scan/source worker lanes admitted across all sources, when present."""

        return self.envelope.field_int("native_relational_source_workers")

    @property
    def operator_workers(self) -> int | None:
        """Return native operator worker lanes admitted across parallel operators, when present."""

        return self.envelope.field_int("native_relational_operator_workers")


# Compatibility name: retained until an announced breaking release.
VortexWorkflowExecutionReport = Result


@dataclass(frozen=True, slots=True)
class RollingFrame:
    """Scoped source-order rolling builder for admitted native Vortex windows."""

    frame: "LazyFrame"
    window: int
    min_periods: int
    center: bool = False

    def _aggregate(
        self,
        aggregate: str,
        column: object,
        *,
        alias: object | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        from ._workflow_reshape import _normalize_rolling_aggregate_target, _vortex_rolling_window_payload
        target_ref = _normalize_rolling_aggregate_target(
            aggregate,
            column,
            alias=alias,
            kwargs=kwargs,
        )
        if kwargs:
            return self.frame._unsupported_operation(
                f"rolling-{aggregate}",
                target_ref,
                check=check,
            )
        payload = _vortex_rolling_window_payload(
            column,
            output_column=alias,
            window_size=self.window,
            min_periods=self.min_periods,
            aggregate=aggregate,
            center=self.center,
        )
        if payload is None:
            return self.frame._unsupported_operation(
                f"rolling-{aggregate}",
                target_ref,
                check=check,
            )
        return self.frame._append(WorkflowOperation("rolling_window", (payload,)))

    def sum(
        self,
        column: object,
        *,
        alias: object | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped source-order rolling sum over one numeric column."""

        return self._aggregate("sum", column, alias=alias, check=check, **kwargs)

    def mean(
        self,
        column: object,
        *,
        alias: object | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped source-order rolling mean over one numeric column."""

        return self._aggregate("mean", column, alias=alias, check=check, **kwargs)

    def count(
        self,
        column: object,
        *,
        alias: object | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped source-order rolling row count over one scalar column."""

        return self._aggregate("count", column, alias=alias, check=check, **kwargs)

    def min(
        self,
        column: object,
        *,
        alias: object | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped source-order rolling minimum over one numeric column."""

        return self._aggregate("min", column, alias=alias, check=check, **kwargs)

    def max(
        self,
        column: object,
        *,
        alias: object | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped source-order rolling maximum over one numeric column."""

        return self._aggregate("max", column, alias=alias, check=check, **kwargs)


@dataclass(frozen=True, slots=True)
class LazyFrame:
    """A lazy ShardLoom workflow plan.

    The object records the requested source and transformations only. It does
    not read data, infer schema, probe object stores, materialize output, or
    invoke external engines. Explicit inspection methods lower the declaration
    to existing ShardLoom CLI JSON report surfaces.
    """

    source: WorkflowSource
    client: ShardLoomClient
    operations: tuple[WorkflowOperation, ...] = ()
    engine_mode: str = "auto"
    resources: ExecutionResources | None = None
    resource_limits: ExecutionResourceLimits | None = None
    _native_plan: NativePlanState = field(default_factory=NativePlanState, init=False, repr=False, compare=False)

    @classmethod
    def from_sql(
        cls, statement: str, client: ShardLoomClient, input_uri: str | None = None,
        input_format: str | None = None, source_bindings: tuple[WorkflowSource, ...] = (),
        *, relations: Mapping[str, "LazyFrame"] | None = None,
        parameters: Mapping[str, object] | None = None,
        resources: ExecutionResources | None = None,
        resource_limits: ExecutionResourceLimits | None = None,
    ) -> "LazyFrame":
        """Declare SQL using the same lazy relation and source owners as readers."""
        from ._connected import normalize_relations, normalize_parameters

        statement = _require_non_empty("SQL statement", statement)
        bound = normalize_relations(relations, client)
        values = normalize_parameters(parameters)
        if (bound or values) and getattr(client, "transport", "subprocess") != "native":
            raise ValueError("named relations and typed parameters require the in-process native transport")
        sources = tuple(source_bindings)
        if input_uri is not None and input_format is not None:
            primary = WorkflowSource(input_format, input_uri)
            matching = tuple(source for source in sources if source.uri == input_uri)
            if any(_public_workflow_input_format(source) != input_format for source in matching):
                raise ValueError(f"conflicting format or schema declarations for source {input_uri!r}")
            if not matching:
                sources = (primary, *sources)
        frame = cls(
            WorkflowSource("sql", "", relation=SqlRelation(statement, sources, bound, values, input_uri, input_format)),
            client, resources=resources, resource_limits=resource_limits,
        )
        if getattr(client, "transport", "subprocess") == "native":
            plan = client._native_backend_for().declaration(frame)
            if bound:
                # Native binding accounts for lexical CTE scopes and source-free
                # relations. Physical source paths cannot identify these policies.
                used = frozenset(plan.bound_input_indices)
                limits = merge_resource_limits(frame.resource_limits, _predicate_limits(
                    tuple(value for index, (_, value) in enumerate(bound) if index in used)
                ))
                if limits != frame.resource_limits:
                    # Resource inheritance changes the action grant only. Keep
                    # the exact declaration used to discover the bound inputs.
                    constrained = _dataclass_replace(frame, resource_limits=limits)
                    object.__setattr__(constrained, "_native_plan", frame._native_plan)
                    frame = constrained
        return frame

    @property
    def statement(self) -> str:
        """Return the SQL description; bound values and relations remain separate."""
        statement = self._relation_statement()
        if statement is None:
            raise ValueError("this declaration has no SQL description")
        return statement

    def _declared_input_kwargs(self, *, include_batches: bool = False) -> dict[str, Any]:
        batches = {} if include_batches else None
        bindings = _workflow_source_bindings(self._declared_sources(), batches=batches)
        payload: dict[str, Any] = {"source_bindings": bindings} if bindings else {}
        if batches is not None:
            payload["input_batches"] = batches
        if self.source.relation is None:
            payload.update(input_uri=self.source.uri, input_format=_public_workflow_input_format(self.source))
        elif self.source.relation.input_uri is not None:
            payload.update(input_uri=self.source.relation.input_uri, input_format=self.source.relation.input_format)
        elif not bindings and (embedded := _embedded_vortex_input_uri(self.source.relation.statement)) is not None:
            payload.update(input_uri=embedded, input_format="vortex")
        return payload

    def _can_pass_relation(self) -> bool:
        # Native actions bind this frame directly. A declaration can also
        # be rendered without an initialized client or execution transport.
        return getattr(self.client, "transport", None) == "native" or self._relation_statement() is not None

    def _action_inputs(self, *, allow_summary: bool = False) -> dict[str, Any] | None:
        """Pass the live declaration in process. Only the CLI needs serialized inputs."""
        if getattr(self.client, "transport", "subprocess") == "native":
            return {"_native_frame": self}
        statement = self._relation_statement()
        if statement is None and not allow_summary:
            return None
        inputs = self._declared_input_kwargs(include_batches=not allow_summary)
        inputs.update(sql_statement=statement, plan_summary=self.operation_summary)
        return inputs

    def _action_policy(self, output: str, policy: str | None, bounded: bool | None):
        # Native admission uses all bound leaves and the resource grant.
        # Inferring a policy from just the first file breaks reversed joins.
        if getattr(self.client, "transport", "subprocess") == "native":
            return ("vortex_middle" if policy is None else policy, bounded is not False)
        if output == "collect" and bounded is None:
            if self.source.relation is None:
                bounded = _workflow_has_limit(self.operations)
            else:
                statement = self._relation_statement()
                bounded = statement is not None and _find_top_level_sql_keyword_outside_quotes(statement, "limit") is not None
        return (_public_workflow_default_execution_policy(self.source) if policy is None else policy, bounded)

    @property
    def _surface(self) -> str:
        return "sql" if self.source.relation is not None else "dataframe"

    def __post_init__(self) -> None:
        limits = merge_resource_limits(
            self.resource_limits, getattr(self.client, "resource_limits", None),
            _predicate_limits(self.operations),
        )
        resources = optional_resources(
            resources=self.resources, inherited=getattr(self.client, "resources", None),
            limits=limits,
        )
        object.__setattr__(self, "resources", resources)
        object.__setattr__(self, "resource_limits", merge_resource_limits(
            limits, resources.limits if resources is not None else None,
        ))

    @property
    def source_format(self) -> str:
        """Return the declared input source format."""

        return self.source.source_format

    @property
    def uri(self) -> str:
        """Return the declared input URI/path."""

        return self.source.uri

    @property
    def operation_summary(self) -> str:
        """Return a deterministic logical-plan summary for report surfaces."""

        parts = [self.source.to_summary()]
        parts.extend(operation.to_summary() for operation in self.operations)
        return " -> ".join(parts)

    def with_engine(self, engine_mode: str) -> "LazyFrame":
        """Return this lazy workflow with a different requested engine mode."""

        return LazyFrame(
            source=self.source,
            client=self.client,
            operations=self.operations,
            engine_mode=_normalize_engine_mode(engine_mode),
            resources=self.resources, resource_limits=self.resource_limits,
        )

    def filter(self, predicate: object) -> "LazyFrame":
        """Return a lazy plan with an added filter predicate."""

        value = _normalize_raw_or_typed_predicate("filter predicate", predicate)
        kind = "having" if self._can_append_having() else "filter"
        operation = WorkflowOperation(
            kind, (value,), _predicate_sources(predicate), resource_limits=_predicate_limits(predicate)
        )
        if kind == "filter" and isinstance(predicate, (PredicateExpression, ColumnExpression)):
            child = predicate._declaration
            if child is not None and not child.aliased:
                _deferred.attach(operation, (child,))
        return self._append(operation)

    def where(self, predicate: object) -> "LazyFrame":
        """Alias for `filter(...)` using familiar SQL/DataFrame naming."""

        return self.filter(predicate)

    def query(
        self,
        expr: object,
        *,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped pandas-style query predicate when admitted."""

        target_ref = _normalize_query_target(expr, kwargs)
        if not kwargs:
            return self.filter(expr)
        return self._unsupported_operation("query", target_ref, check=check)

    def having(
        self,
        predicate: object,
        *,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a lazy plan with an admitted post-aggregate HAVING predicate."""

        value = _normalize_raw_or_typed_predicate("HAVING predicate", predicate)
        if self._can_append_having():
            return self._append(WorkflowOperation("having", (value,), _predicate_sources(predicate), resource_limits=_predicate_limits(predicate)))
        raise ValueError("HAVING must follow the aggregate stage; use filter() after ordering, limit or set operations")

    def select(self, *columns: object) -> "LazyFrame":
        """Return a lazy plan with an added projection."""

        items = _column_items(columns)
        operation = WorkflowOperation(
            "select", tuple(text for text, _ in items), _predicate_sources(columns),
            resource_limits=_predicate_limits(columns),
        )
        declarations = []
        for text, item in items:
            if isinstance(item, ColumnExpression):
                child = item._declaration
            elif isinstance(item, str) and _plain_column_name(text):
                child = _deferred.column(text)
            else:
                child = None
            if child is None or child.name is None:
                # A wildcard, scoped expression or raw SQL item can change the
                # meaning and names of its siblings. Bind that list together.
                break
            declarations.append(child)
        else:
            _deferred.attach(operation, tuple(declarations))
        return self._append(operation)

    def project(self, *columns: object) -> "LazyFrame":
        """Alias for `select(...)` using familiar DataFrame/project naming."""

        return self.select(*columns)

    def rename(
        self,
        columns: Mapping[str, object] | Sequence[tuple[object, object]] | None = None,
        *,
        check: bool = False,
        **named_columns: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Rename columns simultaneously, preserving all other input fields in order."""
        from . import _workflow_edits
        return _workflow_edits.rename(self, columns, check=check, **named_columns)

    def rename_columns(
        self,
        columns: Mapping[str, object] | Sequence[tuple[object, object]] | None = None,
        *,
        check: bool = False,
        **named_columns: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Alias for `rename(...)` using explicit column-transform naming."""

        return self.rename(columns, check=check, **named_columns)

    def drop(
        self,
        *labels: object,
        columns: object | None = None,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Exclude the specified columns from the immediate input."""
        from . import _workflow_edits
        return _workflow_edits.drop(self, *labels, columns=columns, check=check)

    def drop_columns(
        self,
        *columns: object,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Alias for `drop(...)` using explicit column-transform naming."""

        return self.drop(*columns, check=check)

    def dropna(
        self,
        *,
        subset: object | None = None,
        how: str = "any",
        axis: object | None = None,
        thresh: int | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped schema-declared non-null filter when admitted."""
        from . import _workflow_edits
        return _workflow_edits.dropna(
            self, subset=subset, how=how, axis=axis, thresh=thresh, check=check, **kwargs,
        )

    def astype(
        self,
        dtype: object,
        *,
        errors: str = "raise",
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped schema-declared cast projection when admitted."""
        from . import _workflow_edits
        return _workflow_edits.astype(self, dtype, errors=errors, check=check, **kwargs)

    def sample(
        self,
        n: int | None = None,
        fraction: float | None = None,
        seed: int | None = None,
        *,
        frac: float | None = None,
        random_state: int | None = None,
        weights: object | None = None,
        replace: bool = False,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped deterministic sample over admitted Vortex-backed rows."""
        from . import _workflow_sampling
        return _workflow_sampling.sample(
            self, n, fraction, seed, frac=frac, random_state=random_state, weights=weights, replace=replace,
            check=check,
        )

    def explode(
        self,
        *columns: object,
        ignore_index: bool = False,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped native Vortex list explode plan when explicitly shaped."""
        from . import _workflow_reshape
        return _workflow_reshape.explode(self, *columns, ignore_index=ignore_index, check=check)

    def merge(
        self,
        other: "LazyFrame | str",
        *,
        on: object | None = None,
        left_on: object | None = None,
        right_on: object | None = None,
        how: str = "inner",
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped explicit-key merge alias when admitted."""
        from . import _workflow_reshape
        return _workflow_reshape.merge(
            self, other, on=on, left_on=left_on, right_on=right_on, how=how, check=check, **kwargs,
        )

    def concat(
        self,
        others: "LazyFrame | str | Sequence[LazyFrame | str]",
        *,
        axis: int = 0,
        join: str = "outer",
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped row-wise concat over matching projected local-source branches."""
        from . import _workflow_reshape
        return _workflow_reshape.concat(self, others, axis=axis, join=join, check=check, **kwargs)

    def pivot(
        self,
        *,
        index: object | None = None,
        columns: object | None = None,
        values: object | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped native Vortex pivot plan when explicitly shaped."""
        from . import _workflow_reshape
        return _workflow_reshape.pivot(
            self, index=index, columns=columns, values=values, check=check, **kwargs,
        )

    def pivot_table(
        self,
        *,
        values: object | None = None,
        index: object | None = None,
        columns: object | None = None,
        aggfunc: object | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped native Vortex pivot-table plan when explicitly shaped."""
        from . import _workflow_reshape
        return _workflow_reshape.pivot_table(
            self, values=values, index=index, columns=columns, aggfunc=aggfunc, check=check, **kwargs,
        )

    def melt(
        self,
        *,
        id_vars: object | None = None,
        value_vars: object | None = None,
        var_name: object | None = None,
        value_name: object | None = None,
        ignore_index: bool = True,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Reshape explicit value columns or all non-id fields of the preceding stage."""
        from . import _workflow_reshape
        return _workflow_reshape.melt(
            self, id_vars=id_vars, value_vars=value_vars, var_name=var_name, value_name=value_name,
            ignore_index=ignore_index, check=check, **kwargs,
        )

    def rolling(
        self,
        window: object,
        *,
        min_periods: int | None = None,
        center: bool = False,
        check: bool = False,
        **kwargs: object,
    ) -> "RollingFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped source-order rolling builder when admitted."""
        from . import _workflow_reshape
        return _workflow_reshape.rolling(
            self, window, min_periods=min_periods, center=center, check=check, **kwargs,
        )

    def duplicated(
        self,
        subset: object | None = None,
        *,
        keep: str | bool = "first",
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped row-duplicate mask for admitted Vortex-backed rows."""
        from . import _workflow_edits
        return _workflow_edits.duplicated(self, subset, keep=keep, check=check, **kwargs)

    def tail(
        self,
        limit: int = 20,
        *,
        check: bool = False,
    ) -> "LazyFrame":
        """Return a lazy source-order tail window over admitted Vortex-backed rows."""

        _validate_positive_row_count("tail limit", limit)
        return self._append(WorkflowOperation("tail", (str(limit),)))

    def describe(
        self,
        *columns: object,
        check: bool = False,
        **kwargs: object,
    ) -> (
        _reports.WorkflowProfileReport | UnsupportedWorkflowOperationReport
    ):
        """Return a metadata-first profile for admitted local/Vortex columns."""
        from . import _workflow_summary
        return _workflow_summary.describe(self, *columns, check=check, **kwargs)

    def nunique(
        self,
        *columns: object,
        dropna: bool = True,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped one-column count-distinct aggregate when admitted."""
        from . import _workflow_summary
        return _workflow_summary.nunique(self, *columns, dropna=dropna, check=check, **kwargs)

    def value_counts(
        self,
        *columns: object,
        sort: bool = True,
        dropna: bool = True,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped grouped `count(*)` workflow when admitted."""
        from . import _workflow_summary
        return _workflow_summary.value_counts(
            self, *columns, sort=sort, dropna=dropna, check=check, **kwargs,
        )

    def nlargest(
        self,
        n: int,
        columns: object,
        *,
        keep: str = "first",
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped descending top-N workflow when admitted."""
        from . import _workflow_summary
        return _workflow_summary.nlargest(self, n, columns, keep=keep, check=check)

    def nsmallest(
        self,
        n: int,
        columns: object,
        *,
        keep: str = "first",
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped ascending top-N workflow when admitted."""
        from . import _workflow_summary
        return _workflow_summary.nsmallest(self, n, columns, keep=keep, check=check)

    def fillna(
        self,
        value: object | None = None,
        *,
        axis: object | None = None,
        inplace: bool = False,
        method: object | None = None,
        limit: object | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a bounded schema-declared null-fill projection when admitted."""
        from . import _workflow_rewrites
        return _workflow_rewrites.fillna(
            self, value, axis=axis, inplace=inplace, method=method, limit=limit, check=check, **kwargs,
        )

    def fill_null(
        self,
        value: object | None = None,
        *,
        axis: object | None = None,
        inplace: bool = False,
        method: object | None = None,
        limit: object | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Alias for `fillna(...)` using expression-engine null terminology."""
        from . import _workflow_rewrites
        return _workflow_rewrites.fill_null(
            self, value, axis=axis, inplace=inplace, method=method, limit=limit, check=check, **kwargs,
        )

    def isna(
        self,
        *columns: object,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a bounded schema-declared `IS NULL` mask projection when admitted."""
        from . import _workflow_edits
        return _workflow_edits.isna(self, *columns, check=check)

    def isnull(
        self,
        *columns: object,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Alias for `isna(...)` using pandas-style naming."""

        return self.isna(*columns, check=check)

    def notna(
        self,
        *columns: object,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a bounded schema-declared `IS NOT NULL` mask projection when admitted."""
        from . import _workflow_edits
        return _workflow_edits.notna(self, *columns, check=check)

    def notnull(
        self,
        *columns: object,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Alias for `notna(...)` using pandas-style naming."""

        return self.notna(*columns, check=check)

    def mask(
        self,
        cond: object,
        other: object | None = None,
        *,
        axis: object | None = None,
        inplace: bool = False,
        level: object | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped scalar conditional rewrite when the native route can admit it."""
        from . import _workflow_rewrites
        return _workflow_rewrites.mask(
            self, cond, other, axis=axis, inplace=inplace, level=level, check=check, **kwargs,
        )

    def replace(
        self,
        to_replace: object | None = None,
        value: object | None = None,
        *,
        regex: bool = False,
        inplace: bool = False,
        method: object | None = None,
        limit: object | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped scalar value rewrite when the native route can admit it."""
        from . import _workflow_rewrites
        return _workflow_rewrites.replace(
            self, to_replace, value, regex=regex, inplace=inplace, method=method, limit=limit, check=check,
            **kwargs,
        )

    def apply(
        self,
        function: object,
        *args: object,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped ShardLoom plan-transform apply when admitted."""

        if isinstance(function, WorkflowPlanTransform):
            result = function.apply(self, *args, **kwargs)
            if isinstance(result, LazyFrame):
                return result
            return self._unsupported_operation(
                "apply",
                f"plan_transform={function.name};return_type={type(result).__name__}",
                check=check,
            )
        target_ref = _normalize_callable_transform_target(
            "apply",
            function,
            args,
            kwargs,
        )
        return self._unsupported_operation("apply", target_ref, check=check)

    def pipe(
        self,
        function: object,
        *args: object,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped ShardLoom plan-transform pipe when admitted."""

        if isinstance(function, WorkflowPlanTransform):
            result = function.apply(self, *args, **kwargs)
            if isinstance(result, LazyFrame):
                return result
            return self._unsupported_operation(
                "pipe",
                f"plan_transform={function.name};return_type={type(result).__name__}",
                check=check,
            )
        target_ref = _normalize_callable_transform_target(
            "pipe",
            function,
            args,
            kwargs,
        )
        return self._unsupported_operation("pipe", target_ref, check=check)

    def transform(
        self,
        function: object,
        *args: object,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Apply an explicit plan transform or native column-expression mapping."""

        if isinstance(function, WorkflowPlanTransform):
            return self.pipe(function, *args, check=check, **kwargs)
        if isinstance(function, WorkflowColumnTransform) and not args and not kwargs:
            return self.with_columns(function.items, check=check)
        if not args and not kwargs and isinstance(function, Mapping):
            return self.with_columns(function, check=check)
        target_ref = _normalize_callable_transform_target(
            "transform",
            function,
            args,
            kwargs,
        )
        return self._unsupported_operation("transform", target_ref, check=check)

    def applymap(
        self,
        function: object,
        *args: object,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return scoped column transforms while blocking Python cell callables."""

        if isinstance(function, WorkflowColumnTransform) and not args and not kwargs:
            return self.with_columns(function.items, check=check)
        target_ref = _normalize_callable_transform_target(
            "applymap",
            function,
            args,
            kwargs,
        )
        return self._unsupported_operation("applymap", target_ref, check=check)

    def map(
        self,
        function: object,
        *args: object,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return scoped column transforms while blocking Python element callables."""

        if isinstance(function, WorkflowColumnTransform) and not args and not kwargs:
            return self.with_columns(function.items, check=check)
        target_ref = _normalize_callable_transform_target("map", function, args, kwargs)
        return self._unsupported_operation("map", target_ref, check=check)

    def map_rows(
        self,
        function: object,
        *args: object,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return scoped declarative row transforms while blocking Python row callables."""

        if isinstance(function, WorkflowRowTransform) and not args and not kwargs:
            return self.with_columns(function.items, check=check)
        target_ref = _normalize_callable_transform_target(
            "map_rows",
            function,
            args,
            kwargs,
        )
        return self._unsupported_operation("map-rows", target_ref, check=check)

    def eval(
        self,
        expr: object,
        *,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped expression-project assignment when admitted."""
        from . import _workflow_rewrites
        return _workflow_rewrites.eval(self, expr, check=check, **kwargs)

    def distinct(self) -> "LazyFrame":
        """Return a lazy plan with row-level duplicate removal."""

        return self._append(WorkflowOperation("distinct", ()))

    def union(
        self,
        other: "LazyFrame",
        *,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped SQL `UNION` workflow over two local-source plans."""

        return self._union(other, union_all=False, check=check)

    def union_all(
        self,
        other: "LazyFrame",
        *,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped SQL `UNION ALL` workflow over two local-source plans."""

        return self._union(other, union_all=True, check=check)

    def intersect(
        self,
        other: "LazyFrame",
        *,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped SQL `INTERSECT` workflow over two local-source plans."""

        return self._set_operation(
            other,
            operation="intersect",
            keyword="INTERSECT",
            check=check,
        )

    def except_(
        self,
        other: "LazyFrame",
        *,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped SQL `EXCEPT` workflow over two local-source plans."""

        return self.except_rows(other, check=check)

    def except_rows(
        self,
        other: "LazyFrame",
        *,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped SQL `EXCEPT` workflow over two local-source plans."""

        return self._set_operation(
            other,
            operation="except",
            keyword="EXCEPT",
            check=check,
        )

    def subtract(
        self,
        other: "LazyFrame",
        *,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Alias for `except_rows(...)` using familiar DataFrame naming."""

        return self.except_rows(other, check=check)

    def drop_duplicates(
        self,
        subset: object | None = None,
        *,
        keep: str | bool = "first",
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return scoped retained rows after native Vortex row-key deduplication."""
        from . import _workflow_edits
        return _workflow_edits.drop_duplicates(self, subset, keep=keep, check=check, **kwargs)

    def unique(self) -> "LazyFrame":
        """Alias for `distinct()` using familiar DataFrame naming."""

        return self.distinct()

    def set_index(
        self,
        keys: object,
        *,
        drop: bool = True,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Attach scoped index-state metadata without changing encoded row data."""
        from . import _workflow_rewrites
        return _workflow_rewrites.set_index(self, keys, drop=drop, check=check, **kwargs)

    def reset_index(
        self,
        *,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Materialize an explicit source-order row number unless `drop=True` is requested."""
        from . import _workflow_rewrites
        return _workflow_rewrites.reset_index(self, check=check, **kwargs)

    def sort_index(
        self,
        *,
        ascending: bool = True,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Preserve source order when no explicit DataFrame index state exists."""
        from . import _workflow_rewrites
        return _workflow_rewrites.sort_index(self, ascending=ascending, check=check, **kwargs)

    def with_column(
        self,
        name: str,
        expression: object,
        *,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped computed-column workflow when admitted."""

        column_name = _normalize_output_column_name(name)
        expression_sources = _predicate_sources(expression)
        expression_limits = _predicate_limits(expression)
        try:
            literal = (
                expression
                if isinstance(expression, (Decimal, bytes, bytearray, date))
                else _generated_literal_expression(expression)
            )
            expression_sql = "NULL" if literal is None else _sql_literal(literal)
        except (TypeError, ValueError):
            try:
                expression_sql = _sql_computed_projection_expression(expression)
            except (TypeError, ValueError):
                expression_text = _require_non_empty("column expression", expression)
                if self.source.source_format == "vortex" and _sql_text_looks_like_cast(
                    expression_text
                ):
                    return self._append(
                        WorkflowOperation("with_column", (column_name, expression_text), expression_sources, resource_limits=expression_limits)
                    )
                return self._unsupported_operation(
                    "with-column",
                    f"{column_name}={expression_text}",
                    check=check,
                )
        if self._can_pass_relation():
            operation = WorkflowOperation(
                "with_column", (column_name, expression_sql), expression_sources,
                resource_limits=expression_limits,
            )
            if (not expression_sources and isinstance(expression, (ColumnExpression, PredicateExpression))
                    and expression_sql == expression.sql):
                node = _deferred.alias(expression._declaration, column_name)
                if node is not None:
                    _deferred.attach(operation, (node,))
            return self._append(operation)
        return self._unsupported_operation(
            "with-column",
            f"{column_name}={expression_sql}",
            check=check,
        )

    def with_columns(
        self,
        columns: Mapping[str, object] | Sequence[tuple[object, object]] | None = None,
        *,
        check: bool = False,
        **named_expressions: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a workflow with multiple scoped computed columns.

        This is a convenience alias over repeated `with_column(...)` calls. It
        does not widen expression semantics or introduce another execution path.
        """

        items = _normalize_named_projection_items(
            "with_columns",
            columns,
            named_expressions,
        )
        workflow: LazyFrame | UnsupportedWorkflowOperationReport = self
        for name, expression in items:
            if isinstance(workflow, UnsupportedWorkflowOperationReport):
                return workflow
            workflow = workflow.with_column(name, expression, check=check)
        return workflow

    def assign(
        self,
        **named_expressions: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Alias for `with_columns(...)` using pandas-style naming."""

        return self.with_columns(**named_expressions)

    def limit(self, count: int, *, offset: int = 0) -> "LazyFrame":
        """Return a lazy plan with an added count and optional row offset."""

        count, offset = _normalize_limit_range(count, offset)
        values = (str(count),) if offset == 0 else (str(count), str(offset))
        return self._append(WorkflowOperation("limit", values))


    def plan(self, *, check: bool = False) -> OutputEnvelope:
        """Return a side-effect-free input/read planning envelope."""

        if self.source.source_format == "vortex":
            return self.client.vortex_read_plan(self.source.uri, check=check)
        return self.client.input_plan(
            self.source.uri,
            source_format=self.source.source_format,
            check=check,
        )

    def explain(self, *, check: bool = False) -> OutputEnvelope:
        """Inspect native relation bindings without reading inputs or preparing a query.

        A successful declaration report describes logical inputs only. Physical
        planning and resource admission remain part of the requested action.
        The subprocess transport retains the CLI operation-summary contract.
        """

        if self.client.transport == "native":
            return self.client._native_backend_for().explain(self, check=check)
        return self.client.explain(self.operation_summary, check=check)

    def estimate(self, *, check: bool = False) -> OutputEnvelope:
        """Return the CLI estimate envelope for this logical workflow summary."""

        return self.client.estimate(self.operation_summary, check=check)

    def route(
        self,
        *,
        requested_output: str = "collect",
        output_ref: str | os.PathLike[str] | None = None,
        execution_policy: str | None = None,
        materialization_policy: str = "bounded",
        evidence_level: str = "runtime_smoke",
        bounded: bool | None = None,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = False,
    ) -> PublicWorkflowRoute:
        """Return the shared public route envelope for this lazy workflow."""

        effective_execution_policy, normalized_bounded = self._action_policy(
            requested_output, execution_policy, bounded)
        effective_evidence_level = evidence_level
        if (
            evidence_level == "runtime_smoke"
            and _is_declared_local_source(self.source)
        ):
            effective_evidence_level = "production_admitted_local_workflow"
        resource_options = _terminal_resource_kwargs(
            memory_gb, max_parallelism, spill, inherited=self.resources, limits=self.resource_limits,
            memory_bytes=memory_bytes, resources=resources, required=False,
        )
        if getattr(self.client, "transport", "subprocess") == "native":
            allocation = resource_options["resources"]
            return self.client._native_backend_for(allocation).route(
                dict(_native_frame=self, surface=self._surface, requested_output=requested_output,
                     output_ref=output_ref, execution_policy=effective_execution_policy,
                     materialization_policy=materialization_policy, evidence_level=effective_evidence_level,
                     bounded=normalized_bounded, spill=spill),
                allocation, check=check,
            )
        relational_statement = self._relation_statement()
        return self.client.public_workflow_route(
            self._surface,
            **self._declared_input_kwargs(),
            sql_statement=relational_statement,
            plan_summary=self.operation_summary,
            requested_output=requested_output,
            output_ref=output_ref,
            execution_policy=effective_execution_policy,
            materialization_policy=materialization_policy,
            evidence_level=effective_evidence_level,
            bounded=normalized_bounded,
            check=check,
            **resource_options,
        )

    def run(
        self,
        *,
        requested_output: str = "collect",
        output_ref: str | os.PathLike[str] | None = None,
        execution_policy: str | None = None,
        materialization_policy: str = "bounded",
        evidence_level: str = "runtime_smoke",
        bounded: bool | None = None,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = True,
    ) -> PublicWorkflowExecution:
        """Execute this lazy workflow with the ShardLoom engine."""

        effective_execution_policy, normalized_bounded = self._action_policy(
            requested_output, execution_policy, bounded)
        inputs = self._action_inputs(allow_summary=True)
        assert inputs is not None
        return self.client.public_workflow_run(
            self._surface,
            **inputs,
            requested_output=requested_output,
            output_ref=output_ref,
            execution_policy=effective_execution_policy,
            materialization_policy=materialization_policy,
            evidence_level=evidence_level,
            bounded=normalized_bounded,
            **_terminal_resource_kwargs(memory_gb, max_parallelism, spill, inherited=self.resources, limits=self.resource_limits, memory_bytes=memory_bytes, resources=resources),
            check=check,
        )

    def prepare(
        self,
        target_vortex_path: str | os.PathLike[str],
        *,
        evidence_level: str = "production_admitted_local_workflow",
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
        check: bool = True,
    ) -> PublicWorkflowExecution:
        """Load or reuse this source in a Vortex file without executing the query."""

        source = self.source
        if source.relation is not None:
            relation = source.relation
            if relation.input_uri is not None:
                source = next((item for item in relation.source_bindings
                               if item.uri == relation.input_uri),
                              WorkflowSource(relation.input_format or
                                  _source_format_for_local_source_ref(relation.input_uri) or "auto",
                                  relation.input_uri))
            elif len(relation.source_bindings) == 1 and not relation.relations:
                source = relation.source_bindings[0]
            else:
                raise ValueError("prepare() requires one explicit file source; use write_vortex() to execute a composed query")
        return self.client.public_workflow_prepare(
            self._surface,
            input_uri=source.uri,
            input_format=_public_workflow_input_format(source),
            source_schema=_prepare_vortex_schema_hints(source),
            output_ref=target_vortex_path,
            plan_summary=self.operation_summary,
            evidence_level=evidence_level,
            **_terminal_resource_kwargs(memory_gb, max_parallelism,
                memory_bytes=memory_bytes, resources=resources,
                inherited=self.resources, limits=self.resource_limits),
            check=check,
        )

    def profile(
        self,
        limit: int = 100,
        *,
        check: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> (
        _reports.WorkflowProfileReport
        | Result
        | UnsupportedWorkflowOperationReport
    ):
        """Execute one bounded sample and inspect its values/schema in Python.

        This is a data-consuming diagnostic, not a metadata-only explain call.
        """
        from . import _workflow_inspection
        return _workflow_inspection.profile(
            self, limit, check=check, memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
        )

    def collect(
        self,
        *,
        limit: int | None = None,
        reuse: bool = True,
        check: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
    ) -> Result:
        """Collect the complete bounded result through the shared native engine."""
        if limit is not None:
            return self.limit(limit).collect(check=check, reuse=reuse, memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
                                            max_parallelism=max_parallelism, spill=spill)
        inputs = self._action_inputs()
        if inputs is None:
            resolve_resources(memory_gb=memory_gb, memory_bytes=memory_bytes,
                              max_parallelism=max_parallelism, resources=resources,
                              inherited=self.resources, limits=self.resource_limits)
            report = self._unsupported_operation("collect", check=check)
            return Result(self, "collect", report.envelope)
        def execute():
            execution = self.client.public_workflow_run(
                self._surface, **inputs, requested_output="collect",
                execution_policy="vortex_middle", materialization_policy="bounded",
                evidence_level="production_admitted_local_workflow", bounded=True, check=check,
                **_terminal_resource_kwargs(memory_gb, max_parallelism, spill,
                    memory_bytes=memory_bytes, resources=resources,
                    inherited=self.resources, limits=self.resource_limits),
            )
            return Result(self, "collect", execution.envelope)
        return _frame_action(self, "collect", execute, reuse=reuse)

    def iter_batches(
        self, *, batch_rows: int = 2048,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        output_window_bytes: int = 0,
    ):
        """Consume native batches incrementally; use a with block for early close.

        Opt into native two-batch delivery with ``output_window_bytes=4194304``;
        zero keeps ordinary demand. Other plans keep ordinary delivery when the
        native memory scan/projection policy does not admit a window.

        The final iterator report establishes completion. Retained native batch
        buffers remain charged to the original grant until their last owner is
        released; separate Python and consumer allocations use caller memory.
        Supported local files use the shared direct readers for batch consumption.
        """
        inputs = self._action_inputs()
        if inputs is None:
            raise ValueError("batch consumption requires an admitted native SQL declaration")
        return self.client.public_workflow_batches(
            self._surface, batch_rows=batch_rows, **inputs,
            output_window_bytes=output_window_bytes,
            evidence_level="production_admitted_local_workflow",
            **_terminal_resource_kwargs(memory_gb, max_parallelism, spill, inherited=self.resources, limits=self.resource_limits, memory_bytes=memory_bytes, resources=resources),
        )

    def count(
        self,
        *,
        check: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
    ) -> (
        Result | UnsupportedWorkflowOperationReport
    ):
        """Declare COUNT over this complete input; native planning selects its strategy."""
        if not self._can_pass_relation():
            return self._unsupported_operation("count", check=check)
        from . import _reductions
        return self._append(_reductions.count_operation()).collect(
            check=check, memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources, max_parallelism=max_parallelism, spill=spill)

    def write(
        self,
        target_uri: str | os.PathLike[str],
        *,
        output_format: str = "jsonl",
        allow_overwrite: bool = False,
        reuse: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = True,
    ) -> (
        Result | UnsupportedWorkflowOperationReport
    ):
        """Write this complete native declaration through the requested output adapter."""
        normalized_output_format = _normalize_local_output_format(output_format)
        requested_output = _public_write_request_for_format(normalized_output_format)
        return self._public_workflow_write_report(
            target_uri, requested_output=requested_output, allow_overwrite=allow_overwrite, reuse=reuse,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources, max_parallelism=max_parallelism, spill=spill, check=check,
        )

    def write_jsonl(
        self,
        target_uri: str | os.PathLike[str],
        *,
        allow_overwrite: bool = False,
        reuse: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = True,
    ) -> Result | UnsupportedWorkflowOperationReport:
        """Alias for `write(..., output_format="jsonl")`."""

        return self.write(
            target_uri,
            output_format="jsonl",
            allow_overwrite=allow_overwrite,
            reuse=reuse,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism,
            spill=spill,
            check=check,
        )

    def write_json(
        self,
        target_uri: str | os.PathLike[str],
        *,
        allow_overwrite: bool = False,
        reuse: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = True,
    ) -> Result | UnsupportedWorkflowOperationReport:
        """Alias for `write(..., output_format="json")` (one JSON array)."""

        return self.write(
            target_uri,
            output_format="json",
            allow_overwrite=allow_overwrite,
            reuse=reuse,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism,
            spill=spill,
            check=check,
        )

    def write_csv(
        self,
        target_uri: str | os.PathLike[str],
        *,
        allow_overwrite: bool = False,
        reuse: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = True,
    ) -> Result | UnsupportedWorkflowOperationReport:
        """Alias for `write(..., output_format="csv")`."""

        return self.write(
            target_uri,
            output_format="csv",
            allow_overwrite=allow_overwrite,
            reuse=reuse,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism,
            spill=spill,
            check=check,
        )

    def write_parquet(
        self,
        target_uri: str | os.PathLike[str],
        *,
        allow_overwrite: bool = False,
        reuse: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = True,
    ) -> Result | UnsupportedWorkflowOperationReport:
        """Alias for `write(..., output_format="parquet")`.

        The CLI must be built with `--features universal-format-io`; default
        binaries return ShardLoom's deterministic Parquet sink blocker.
        """

        return self.write(
            target_uri,
            output_format="parquet",
            allow_overwrite=allow_overwrite,
            reuse=reuse,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism,
            spill=spill,
            check=check,
        )

    def write_arrow_ipc(
        self,
        target_uri: str | os.PathLike[str],
        *,
        allow_overwrite: bool = False,
        reuse: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = True,
    ) -> Result | UnsupportedWorkflowOperationReport:
        """Alias for `write(..., output_format="arrow-ipc")`.

        The CLI must be built with `--features universal-format-io`; default
        binaries return ShardLoom's deterministic Arrow IPC sink blocker.
        """

        return self.write(
            target_uri,
            output_format="arrow-ipc",
            allow_overwrite=allow_overwrite,
            reuse=reuse,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism,
            spill=spill,
            check=check,
        )

    def write_avro(
        self,
        target_uri: str | os.PathLike[str],
        *,
        allow_overwrite: bool = False,
        reuse: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = True,
    ) -> Result | UnsupportedWorkflowOperationReport:
        """Alias for `write(..., output_format="avro")`.

        The CLI must be built with `--features universal-format-io`; default
        binaries return ShardLoom's deterministic Avro sink blocker.
        """

        return self.write(
            target_uri,
            output_format="avro",
            allow_overwrite=allow_overwrite,
            reuse=reuse,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism,
            spill=spill,
            check=check,
        )

    def write_orc(
        self,
        target_uri: str | os.PathLike[str],
        *,
        allow_overwrite: bool = False,
        reuse: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = True,
    ) -> Result | UnsupportedWorkflowOperationReport:
        """Alias for `write(..., output_format="orc")`.

        The CLI must be built with `--features universal-format-io`; default
        binaries return ShardLoom's deterministic ORC sink blocker.
        """

        return self.write(
            target_uri,
            output_format="orc",
            allow_overwrite=allow_overwrite,
            reuse=reuse,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism,
            spill=spill,
            check=check,
        )

    def fanout(
        self,
        outputs: Mapping[str, CommandPart] | Sequence[tuple[str, CommandPart]],
        *,
        allow_overwrite: bool = False,
        reuse: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = True,
    ) -> (
        Result | UnsupportedWorkflowOperationReport
    ):
        """Write one declared workflow through the common multi-output owner."""
        normalized_outputs = _normalize_fanout_outputs(outputs)
        output_format, output_path = normalized_outputs[0]
        return self._public_workflow_write_report(
            output_path, requested_output=_public_write_request_for_format(output_format),
            allow_overwrite=allow_overwrite, fanout_outputs=normalized_outputs[1:],
            reuse=reuse,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources, max_parallelism=max_parallelism, spill=spill, check=check,
        )

    def to_pandas(
        self,
        *,
        limit: int | None = None,
        check: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> object | UnsupportedWorkflowOperationReport:
        """Return a pandas DataFrame at an explicit bounded materialization boundary."""

        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        pandas = _optional_module("pandas")
        if pandas is None:
            return self._unsupported_operation(
                "to-pandas",
                "missing optional dependency: pandas",
                check=check,
            )
        report = self._bounded_materialization_report(limit=limit, check=check, resources=allocation)
        if isinstance(report, UnsupportedWorkflowOperationReport):
            return report
        return _result_to_pandas(report, pandas)

    def to_arrow(
        self,
        *,
        limit: int | None = None,
        check: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> object | UnsupportedWorkflowOperationReport:
        """Return a PyArrow table at an explicit bounded materialization boundary."""

        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        pyarrow = _optional_module("pyarrow")
        if pyarrow is None:
            return self._unsupported_operation(
                "to-arrow",
                "missing optional dependency: pyarrow",
                check=check,
            )
        report = self._bounded_materialization_report(limit=limit, check=check, resources=allocation)
        if isinstance(report, UnsupportedWorkflowOperationReport):
            return report
        return _result_to_arrow_table(report, pyarrow)

    def to_arrow_table(
        self,
        *,
        limit: int | None = None,
        check: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> object | UnsupportedWorkflowOperationReport:
        """Return a PyArrow table for admitted bounded local-source workflows."""

        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        pyarrow = _optional_module("pyarrow")
        if pyarrow is None:
            return self._unsupported_operation(
                "to-arrow-table",
                "missing optional dependency: pyarrow",
                check=check,
            )
        report = self._bounded_materialization_report(limit=limit, check=check, resources=allocation)
        if isinstance(report, UnsupportedWorkflowOperationReport):
            return report
        return _result_to_arrow_table(report, pyarrow)

    def to_arrow_ipc(
        self,
        *,
        limit: int | None = None,
        check: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> bytes | UnsupportedWorkflowOperationReport:
        """Return Arrow IPC stream bytes for admitted bounded local-source workflows."""

        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        pyarrow = _optional_module("pyarrow")
        if pyarrow is None:
            return self._unsupported_operation(
                "to-arrow-ipc",
                "missing optional dependency: pyarrow",
                check=check,
            )
        report = self._bounded_materialization_report(limit=limit, check=check, resources=allocation)
        if isinstance(report, UnsupportedWorkflowOperationReport):
            return report
        return _result_to_arrow_ipc(report, pyarrow)

    def to_numpy(
        self,
        *,
        limit: int | None = None,
        check: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> object | UnsupportedWorkflowOperationReport:
        """Return a NumPy array for admitted bounded local-source workflow rows."""

        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        numpy = _optional_module("numpy")
        if numpy is None:
            return self._unsupported_operation(
                "to-numpy",
                "missing optional dependency: numpy",
                check=check,
            )
        report = self._bounded_materialization_report(limit=limit, check=check, resources=allocation)
        if isinstance(report, UnsupportedWorkflowOperationReport):
            return report
        return _result_to_numpy(report, numpy)

    def to_python_objects(
        self,
        *,
        check: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> tuple[Mapping[str, Any], ...] | UnsupportedWorkflowOperationReport:
        """Return bounded Python row objects for admitted local-source workflows."""

        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        report = self._bounded_materialization_report(limit=None, check=check, resources=allocation)
        if isinstance(report, UnsupportedWorkflowOperationReport):
            return report
        return report.python_objects

    def prepare_vortex(
        self,
        target_vortex_path: str | os.PathLike[str] | None = None,
        *,
        workspace: str | os.PathLike[str] | None = None,
        input_format: str | None = None,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        allow_overwrite: bool = False,
        certification_level: str = "ingest_certified",
        check: bool = True,
    ) -> _client.VortexIngestSmokeReport | Result | UnsupportedWorkflowOperationReport:
        """Prepare this raw local source into a caller-owned `VortexPreparedState`.

        When `workspace` is supplied without `target_vortex_path`, the target is derived as
        `<workspace>/<source-stem>.vortex`. The real CLI `vortex-prepare` route writes the selected
        single `.vortex` artifact and reports no-sidecar evidence; callers opt into replacing an
        existing artifact with ``allow_overwrite=True`` when the writer admits replacement.
        """

        resources = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes, max_parallelism=max_parallelism,
            resources=resources, inherited=self.resources, limits=self.resource_limits,
        )
        if self.engine_mode not in {"auto", "batch"}:
            raise ValueError(
                "LazyFrame.prepare_vortex currently supports engine_mode='auto' or 'batch' "
                "for scoped local batch preparation; live/hybrid preparation remains gated"
            )
        if self.source.memory_input:
            target = _generated_prepared_vortex_target_path(
                self.source.uri.rsplit("/", 1)[-1],
                target_vortex_path=target_vortex_path, workspace=workspace,
            )
            return self.write_vortex(
                target, allow_overwrite=allow_overwrite, check=check,
                resources=resources,
            )
        if self.source.source_format == "vortex":
            raise ValueError(
                "LazyFrame.prepare_vortex starts from raw compatibility input; "
                "read_vortex(...) sources are already Vortex-native"
            )
        if not _is_declared_local_source(self.source):
            raise ValueError(
                "LazyFrame.prepare_vortex requires a local CSV, JSON/JSONL/NDJSON, Parquet, "
                "Arrow IPC, Avro, or ORC source"
            )
        if self.operations:
            raise ValueError(
                "LazyFrame.prepare_vortex prepares the raw local source before query operators; "
                "call it directly on read_*(...) or use write_vortex(...) for a query-result sink"
            )
        target = _prepared_vortex_target_path(
            self.source.uri,
            target_vortex_path=target_vortex_path,
            workspace=workspace,
        )
        return self.client.vortex_prepare(
            self.source.uri,
            target,
            input_format=input_format,
            schema=_prepare_vortex_schema_hints(self.source),
            allow_overwrite=allow_overwrite,
            certification_level=certification_level,
            memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources,
            max_parallelism=max_parallelism,
            check=check,
        )

    def write_vortex(
        self,
        target_uri: str | os.PathLike[str],
        *,
        allow_overwrite: bool = False,
        reuse: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        check: bool = True,
    ) -> Result | UnsupportedWorkflowOperationReport:
        """Write native Vortex output through the common output adapter contract."""
        return self.write(target_uri, output_format="vortex", allow_overwrite=allow_overwrite, reuse=reuse,
                          memory_gb=memory_gb, memory_bytes=memory_bytes, resources=resources, max_parallelism=max_parallelism, spill=spill, check=check)


    def _public_workflow_write_report(
        self,
        target_uri: str | os.PathLike[str],
        *,
        requested_output: str,
        allow_overwrite: bool,
        check: bool,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        fanout_outputs: Sequence[tuple[str, CommandPart]] | None = None,
        reuse: bool = True,
    ) -> Result | UnsupportedWorkflowOperationReport:
        inputs = self._action_inputs()
        if inputs is None:
            operation = "fanout" if fanout_outputs is not None else requested_output
            return self._unsupported_operation(operation, str(target_uri), check=check)
        if "sql_statement" in inputs:
            inputs["source_schema"] = _prepare_vortex_schema_hints(self.source)

        def execute():
            execution = self.client.public_workflow_run(
                self._surface,
                **inputs,
                requested_output=requested_output,
                output_ref=target_uri,
                fanout_outputs=fanout_outputs,
                materialization_policy="bounded",
                evidence_level="production_admitted_local_workflow",
                bounded=True,
                allow_overwrite=allow_overwrite,
                **_terminal_resource_kwargs(memory_gb, max_parallelism, spill, inherited=self.resources, limits=self.resource_limits, memory_bytes=memory_bytes, resources=resources),
                check=check,
            )
            return Result(
                workflow=self, operation=requested_output, envelope=execution.envelope,
            )
        return _frame_action(self, "fanout" if fanout_outputs is not None else "write", execute, reuse=reuse)

    def sql(
        self,
        statement: str,
        *,
        name: str = "this",
        parameters: Mapping[str, object] | None = None,
        check: bool = False,
    ) -> "LazyFrame":
        """Query this lazy relation by name, without executing or copying it."""
        frame = LazyFrame.from_sql(statement, self.client, relations={name: self}, parameters=parameters,
            resources=self.resources, resource_limits=self.resource_limits)
        if self.source._session is not None:
            from .session import _session_frame
            frame = _session_frame(self.source._session, frame)
        return frame

    def join_asof(
        self,
        other: "LazyFrame",
        *,
        on: str | None = None,
        left_on: str | None = None,
        right_on: str | None = None,
        by: str | Sequence[str] | None = None,
        left_by: str | Sequence[str] | None = None,
        right_by: str | Sequence[str] | None = None,
        strategy: str = "backward",
        tolerance: int | None = None,
        allow_exact_matches: bool = True,
    ) -> "LazyFrame":
        """Match one right row per left row, preserving left order.

        Inputs may be unsorted. ``by`` keys use ordinary SQL NULL semantics.
        Tolerance is inclusive in ordering-key ticks (date32 days, date64
        milliseconds, otherwise the type's unit). Temporal metadata must agree.
        Backward chooses the last equal right key; forward the first. Nearest
        prefers backward on a distance tie. Output names use ``f.`` and ``d.``
        for the left and right fields, as in :meth:`join`.
        """
        if not isinstance(other, LazyFrame):
            raise TypeError("join_asof() requires another LazyFrame")
        if other.client is not self.client:
            raise ValueError("joined relation belongs to another context")
        if on is not None:
            if left_on is not None or right_on is not None:
                raise ValueError("join_asof() accepts on= or left_on=/right_on=")
            left_on = right_on = on
        if left_on is None or right_on is None:
            raise ValueError("join_asof() requires on= or both left_on= and right_on=")
        left_key = _normalize_output_column_name(left_on)
        right_key = _normalize_output_column_name(right_on)
        if by is not None:
            if left_by is not None or right_by is not None:
                raise ValueError("join_asof() accepts by= or left_by=/right_by=")
            left_by = right_by = by
        def keys(value: str | Sequence[str] | None) -> tuple[str, ...]:
            return () if value is None else tuple(
                _normalize_output_column_name(name) for name in _normalize_columns((value,))
            )
        left_keys, right_keys = keys(left_by), keys(right_by)
        if len(left_keys) != len(right_keys):
            raise ValueError("join_asof() requires equally many left and right partition keys")
        if strategy not in {"backward", "forward", "nearest"}:
            raise ValueError("as-of strategy must be backward, forward or nearest")
        if type(allow_exact_matches) is not bool:
            raise TypeError("allow_exact_matches must be a bool")
        if tolerance is not None and (type(tolerance) is not int or not 0 <= tolerance <= (1 << 64) - 1):
            raise ValueError("as-of tolerance must be a nonnegative uint64 number of ordering-key ticks")
        right_statement = other._join_reference()
        if right_statement is None or not self._can_pass_relation():
            raise ValueError("join_asof() requires two admitted native relations")
        return self._append(WorkflowOperation(
            "join_asof",
            (other.source.uri, left_key, right_key, ",".join(left_keys), ",".join(right_keys),
             strategy, "" if tolerance is None else str(tolerance), "true" if allow_exact_matches else "false"),
            source_bindings=self._join_bindings(other), right_statement=right_statement,
            resource_limits=_predicate_limits(other), right_frame=other,
        ))

    def join(
        self,
        other: "LazyFrame | str",
        *,
        on: str | Sequence[str] | None = None,
        condition: object | None = None,
        how: str = "inner",
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped local-source join workflow when admitted."""

        normalized_how = _normalize_join_how(how)
        if on is not None and condition is not None:
            raise ValueError("join() accepts either on= equi keys or condition=, not both")
        normalized_condition = (
            None if condition is None else _normalize_join_condition(condition)
        )
        if normalized_how == "cross" and normalized_condition is not None:
            raise ValueError("cross joins do not accept condition=; use filter() after join()")
        columns = "" if on is None else _join_key_names(on)
        joined = self._joined_frame(other, columns, normalized_how, normalized_condition, condition)
        if joined is not None:
            return joined
        right_summary = _workflow_target_summary(other)
        target = f"{normalized_how}:{columns}:{normalized_condition or ''}:{right_summary}"
        right_vortex = (
            other.source.source_format == "vortex" if isinstance(other, LazyFrame)
            else _is_local_vortex_source_ref(right_summary)
        )
        if self.source.source_format == "vortex" or right_vortex:
            return self._unsupported_operation("native-vortex-join", target, check=check)
        return self._unsupported_operation("join", target, check=check)

    def _join_bindings(self, other, condition=None) -> tuple[WorkflowSource, ...]:
        # A native join already retains its right frame in a named slot.
        # Only an expression using that same frame needs a second name.
        if getattr(self.client, "transport", None) == "native":
            return _predicate_sources(condition)
        return _predicate_sources(other, condition)

    def _join_reference(self) -> str | None:
        # The native binder retains the frame. Never expand its stages here.
        if getattr(self.client, "transport", None) == "native":
            return f"SELECT * FROM {self._bound_relation_source().uri}"
        return self._relation_statement()

    def _joined_frame(
        self,
        other: "LazyFrame | str",
        columns: str,
        how: str,
        predicate: str | None = None,
        condition: object | None = None,
    ) -> "LazyFrame | None":
        right_statement = None
        if isinstance(other, LazyFrame):
            if other.client is not self.client:
                raise ValueError("joined relation belongs to another context")
            right_uri = other.source.uri
            rendered = other._join_reference()
            if rendered is None:
                return None
            if (other.operations or other.source.relation is not None
                    or getattr(self.client, "transport", None) == "native"):
                right_statement = rendered
        else:
            right_uri = _require_non_empty("join right source", other)
            if not (_source_format_for_local_source_ref(right_uri) or _is_local_vortex_source_ref(right_uri)):
                return None
        if not (columns or predicate is not None or how == "cross") or not self._can_pass_relation():
            return None
        return self._append(WorkflowOperation(
            "join", (right_uri, columns, columns, how, "f", "d", predicate or ""),
            source_bindings=self._join_bindings(other, condition),
            right_statement=right_statement,
            resource_limits=_predicate_limits(other, condition),
            right_frame=other if isinstance(other, LazyFrame) else None,
        ))

    def group_by(self, *columns: object) -> "GroupedLazyFrame":
        """Return a grouped lazy workflow handle for scoped aggregation."""

        return GroupedLazyFrame(
            workflow=self,
            columns=_normalize_columns(columns),
            source_bindings=_predicate_sources(columns),
            resource_limits=_predicate_limits(columns),
        )

    def resample(
        self,
        time: object,
        every: int,
        unit: str,
        *,
        by: str | Iterable[str] = (),
        origin: int | None = None,
        month_end: str = "reject",
        ambiguity: str = "reject",
    ) -> "GroupedLazyFrame":
        """Group rows by a declared temporal bucket and optional partition keys.

        Bucket calculation and aggregation are performed by the native temporal
        and grouping owners when the workflow is executed.
        """

        time_column = _normalize_temporal_grid_column(time, "time")
        keys = _normalize_temporal_grid_keys(by, time_column)
        spacing = _normalize_temporal_grid_int("every", every, required=True)
        if spacing <= 0:
            raise ValueError("resample spacing must be a positive integer")
        normalized_unit = _normalize_temporal_grid_unit(unit)
        normalized_origin = _normalize_temporal_grid_int("origin", origin)
        normalized_month_end, normalized_ambiguity = _normalize_temporal_grid_policies(
            month_end, ambiguity,
        )
        bucket = col(time_column).temporal_bucket(
            spacing, normalized_unit, origin=normalized_origin,
            month_end=normalized_month_end, ambiguity=normalized_ambiguity,
        )
        bucketed = self.with_column(time_column, bucket)
        return bucketed.group_by(*keys, time_column)

    def gap_fill(
        self,
        time: object,
        every: int,
        unit: str,
        *,
        by: str | Iterable[str] = (),
        start: int | None = None,
        end: int | None = None,
        origin: int | None = None,
        month_end: str = "reject",
        ambiguity: str = "reject",
    ) -> "LazyFrame":
        """Declare native insertion of missing points on an aligned time grid.

        This records literal controls only; it does not inspect or load source
        rows. Bounds and origin are signed 64-bit ticks in the source domain.
        """

        time_column = _normalize_temporal_grid_column(time, "time")
        keys = _normalize_temporal_grid_keys(by, time_column)
        spacing = _normalize_temporal_grid_int("every", every, required=True)
        if spacing <= 0:
            raise ValueError("gap fill spacing must be a positive integer")
        normalized_unit = _normalize_temporal_grid_unit(unit)
        normalized_start = _normalize_temporal_grid_int("start", start)
        normalized_end = _normalize_temporal_grid_int("end", end)
        normalized_origin = _normalize_temporal_grid_int("origin", origin)
        normalized_month_end, normalized_ambiguity = _normalize_temporal_grid_policies(
            month_end, ambiguity,
        )
        return self._append(WorkflowOperation("gap_fill", (
            time_column,
            str(spacing),
            normalized_unit,
            ",".join(keys),
            "NULL" if normalized_start is None else str(normalized_start),
            "NULL" if normalized_end is None else str(normalized_end),
            "NULL" if normalized_origin is None else str(normalized_origin),
            normalized_month_end,
            normalized_ambiguity,
        )))

    def groupby(self, *columns: object) -> "GroupedLazyFrame":
        """Alias for `group_by(...)` using pandas-style naming."""

        return self.group_by(*columns)

    def grouping_sets(self, *sets: object, distinct: bool = False) -> "GroupedLazyFrame":
        """Group over explicit key sets; an empty tuple/list denotes the total.

        Example: frame.grouping_sets(["region", "currency"], ["region"], []).agg(...).
        Duplicate sets are retained unless distinct=True.
        """
        return _grouping_frame(self, "GROUPING SETS", sets, distinct=distinct)

    def rollup(self, *columns: object) -> "GroupedLazyFrame":
        """Group over key prefixes; a tuple/list of keys is one rollup unit."""
        return _grouping_frame(self, "ROLLUP", columns)

    def cube(self, *columns: object) -> "GroupedLazyFrame":
        """Group over key subsets; expansion is admitted by the native memory owner."""
        return _grouping_frame(self, "CUBE", columns)

    def aggregate(
        self,
        *expressions: object,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scalar aggregate workflow when admitted, otherwise report unsupported."""

        from . import _reductions
        return _reductions.aggregate(self, expressions, None, check=check)

    def map_batches(self, function) -> "LazyFrame":
        """Apply a registered rowwise function at this exact plan position.

        Register with ``context.batch_functions.register``. The immutable handle
        captures typed, trusted code; no callback runs during plan construction.
        Functions receive a RecordBatch and cooperative invocation context, and
        must preserve row count/order. This requires the native transport.
        """
        from ._batch_function import BatchFunction
        if not isinstance(function, BatchFunction):
            raise TypeError("map_batches requires a registered BatchFunction handle")
        function._for_client(self.client)
        frame = self._append(WorkflowOperation("application_batch", (function.name, function.version), batch_function=function))
        self.client._native_backend_for().declaration(frame)
        return frame

    def observe(self, name: str, *expressions: object, **named_expressions: object) -> "LazyFrame":
        """Measure COUNT, SUM, MIN and MAX here during the eventual native action.

        The returned frame retains the same rows. Names must be unique across
        the action, and metrics become available on its completed Result.
        Scalar expressions inside aggregates use native type and null rules.
        """
        from ._connected import identifier
        name = identifier(name, label="observation name")
        if getattr(self.client, "transport", "subprocess") != "native":
            raise ValueError("observations require the in-process native transport")
        values = list(_normalize_columns(expressions)) if expressions else []
        values.extend(_format_named_aggregate(alias, expression) for alias, expression in named_expressions.items())
        if not values:
            raise ValueError("observation requires at least one aggregate")
        if _predicate_sources(expressions, named_expressions):
            raise ValueError("observation metrics cannot read another relation")
        frame = self._append(WorkflowOperation("observe", (name, *values),
            resource_limits=_predicate_limits(expressions, named_expressions)))
        self.client._native_backend_for().declaration(frame)
        return frame

    def agg(
        self,
        *expressions: object,
        check: bool = False,
        **named_expressions: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scalar aggregate workflow for positional expressions when admitted."""

        from . import _reductions
        return _reductions.aggregate(self, expressions, named_expressions, check=check)

    def sort(
        self,
        *columns: object,
        descending: bool = False,
        nulls: str | None = None,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped sort workflow when admitted, otherwise report unsupported."""

        normalized_columns = _normalize_columns(columns)
        direction = "desc" if descending else "asc"
        null_ordering = _normalize_sort_nulls(nulls)
        target = f"{direction}:{','.join(normalized_columns)}"
        if null_ordering is not None:
            target = f"{target}:nulls_{null_ordering}"
        if self._can_append_sort(normalized_columns):
            return self._append(
                WorkflowOperation(
                    "sort",
                    _format_sort_operation_values(
                        direction,
                        normalized_columns,
                        null_ordering,
                    ),
                    _predicate_sources(columns),
                    resource_limits=_predicate_limits(columns),
                )
            )
        return self._unsupported_operation("sort", target, check=check)

    def order_by(
        self,
        *columns: object,
        descending: bool = False,
        nulls: str | None = None,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Alias for `sort(...)` using SQL-style naming."""

        return self.sort(*columns, descending=descending, nulls=nulls, check=check)

    def sort_by(
        self,
        *columns: object,
        descending: bool = False,
        nulls: str | None = None,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Alias for `sort(...)` using familiar DataFrame naming."""

        return self.sort(*columns, descending=descending, nulls=nulls, check=check)

    def sort_values(
        self,
        *columns: object,
        descending: bool = False,
        nulls: str | None = None,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Alias for `sort(...)` using pandas-style naming."""

        return self.sort(*columns, descending=descending, nulls=nulls, check=check)

    def window(
        self,
        *expressions: object,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Declare native window projections, including SQL frame bounds and exclusions."""

        values = _normalize_window_expressions(expressions)
        target = ",".join(values)
        if values and self._can_pass_relation():
            return self._append(WorkflowOperation(
                "window", values, _predicate_sources(expressions),
                resource_limits=_predicate_limits(expressions),
            ))
        return self._unsupported_operation("window", target, check=check)

    def schema_contract(
        self,
        schema: Mapping[str, object],
        *,
        check: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> _reports.WorkflowSchemaValidationReport | UnsupportedWorkflowOperationReport:
        """Alias for exact bounded schema validation over admitted local-source workflows."""

        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        return self.validate_schema(schema, check=check, resources=allocation)

    def schema(
        self,
        *,
        check: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> tuple[tuple[str, ResultType], ...]:
        """Inspect typed native metadata without sampling rows or opening producers.

        Data-dependent schemas are available on the completed Result. Explicit
        sampled diagnostics remain available through describe_schema().
        """

        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        self.client._ensure_open()
        if getattr(self.client, "transport", "subprocess") != "native":
            raise ValueError("metadata schema inspection requires the in-process native transport")
        return self.client._native_backend_for().schema(self, allocation)

    def describe_schema(
        self,
        *,
        check: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> _reports.WorkflowSchemaReport | UnsupportedWorkflowOperationReport:
        """Return detailed bounded schema evidence for admitted local-source workflows."""
        from . import _workflow_inspection
        return _workflow_inspection.describe_schema(
            self, check=check, memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
        )

    def validate_schema(
        self,
        schema: Mapping[str, object],
        *,
        check: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> _reports.WorkflowSchemaValidationReport | UnsupportedWorkflowOperationReport:
        """Validate an expected schema against admitted local-source rows."""
        from . import _workflow_inspection
        return _workflow_inspection.validate_schema(
            self, schema, check=check, memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
        )

    def data_quality_check(
        self,
        *checks: object,
        check: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> _reports.WorkflowDataQualityReport | UnsupportedWorkflowOperationReport:
        """Run bounded data-quality checks for admitted local-source workflows."""
        from . import _workflow_inspection
        return _workflow_inspection.data_quality_check(
            self, *checks, check=check, memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
        )

    def data_quality(
        self,
        *checks: object,
        check: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> _reports.WorkflowDataQualityReport | UnsupportedWorkflowOperationReport:
        """Alias for bounded data-quality checks."""

        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        return self.data_quality_check(*checks, check=check, resources=allocation)

    def data_quality_summary(
        self,
        *,
        check: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> _reports.WorkflowDataQualityReport | UnsupportedWorkflowOperationReport:
        """Return bounded null-count and schema summary for admitted workflows."""
        from . import _workflow_inspection
        return _workflow_inspection.data_quality_summary(
            self, check=check, memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
        )

    def quarantine(
        self,
        target_uri: str | os.PathLike[str] | None = None,
        *checks: object,
        output_format: str | None = None,
        limit: int = 100,
        allow_overwrite: bool = False,
        check: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> _reports.WorkflowQuarantineReport | UnsupportedWorkflowOperationReport:
        """Return bounded quarantine evidence for admitted local-source workflows."""
        from . import _workflow_inspection
        return _workflow_inspection.quarantine(
            self, target_uri, *checks, output_format=output_format, limit=limit,
            allow_overwrite=allow_overwrite, check=check, memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
        )

    def preview(
        self,
        limit: int = 20,
        *,
        check: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> Result | UnsupportedWorkflowOperationReport:
        """Return a bounded local preview when admitted, otherwise report unsupported."""

        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        _validate_positive_row_count("preview limit", limit)
        return self.limit(limit).collect(check=check, resources=allocation)

    def head(
        self,
        limit: int = 20,
        *,
        check: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> Result | UnsupportedWorkflowOperationReport:
        """Return a bounded preview report using familiar DataFrame naming."""

        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        _validate_positive_row_count("head limit", limit)
        return self.limit(limit).collect(check=check, resources=allocation)

    def take(
        self,
        count: int,
        *,
        check: bool = True,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> Result | UnsupportedWorkflowOperationReport:
        """Return a bounded preview report for the requested row count."""

        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        _validate_positive_row_count("take limit", count)
        return self.limit(count).collect(check=check, resources=allocation)

    def display(
        self,
        limit: int = 20,
        *,
        check: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> _reports.WorkflowNotebookPreview | UnsupportedWorkflowOperationReport:
        """Return a bounded notebook/display preview for admitted workflows."""
        from . import _workflow_inspection
        return _workflow_inspection.display(
            self, limit, check=check, memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
        )

    def certify(self, *, check: bool = False) -> WorkflowCertificationReport:
        """Return validation reports for this workflow without executing it."""

        return WorkflowCertificationReport(
            workflow=self,
            execution_certificate_plan=self.client.execution_certificate_plan(check=check),
            native_io_envelope_plan=self.client.native_io_envelope_plan(check=check),
            certification_capabilities=self.client.capabilities("certification", check=check),
        )

    def engine_selection(
        self,
        *,
        boundedness: str = "snapshot",
        update_mode: str = "snapshot",
        output_mode: str = "snapshot",
        check: bool = False,
    ) -> _client.EngineSelectionPlan:
        """Return engine selection/rejection for this lazy workflow."""

        return self.client.engine_selection_plan(
            self.engine_mode,
            boundedness=boundedness,
            update_mode=update_mode,
            output_mode=output_mode,
            check=check,
        )

    def unsupported_report(self, *, check: bool = False) -> UnsupportedWorkflowReport:
        """Collect unsupported diagnostics and no-fallback evidence for the workflow."""

        return UnsupportedWorkflowReport(
            workflow=self,
            input_plan=self.plan(check=check),
            explain=self.explain(check=check),
            estimate=self.estimate(check=check),
            certification=self.certify(check=check),
        )

    def _append(self, operation: WorkflowOperation, *following: WorkflowOperation) -> "LazyFrame":
        return LazyFrame(
            source=self.source,
            client=self.client,
            operations=(*self.operations, operation, *following),
            engine_mode=self.engine_mode,
            resources=self.resources, resource_limits=self.resource_limits,
        )

    def _with_rewritten_projection(
        self, projection: tuple[str, ...] | None, *, wildcard: str | None = None,
    ) -> "LazyFrame":
        # A declared list supports name validation while composing. When the real
        # input is open-ended only the wildcard edit may bind that projection.
        if projection is None:
            if wildcard is None:
                raise ValueError("a column edit requires a projection")
            return self._append(WorkflowOperation("select", (wildcard,)))
        return self._append(WorkflowOperation(
            "select", projection, projection_sql=(wildcard,) if wildcard else None,
        ))

    def _with_filter_condition(self, predicate: str) -> "LazyFrame":
        # The predicate observes this stage's values and evaluation domain.
        # Rewriting an earlier filter can cross callbacks, projections or
        # observations, changing both results and which failures are observed.
        # Keep placement explicit and leave admitted rewrites to native planning.
        return self._append(WorkflowOperation("filter", (predicate,)))

    def _union(
        self,
        other: "LazyFrame",
        *,
        union_all: bool,
        check: bool,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        operation = "union-all" if union_all else "union"
        keyword = "UNION ALL" if union_all else "UNION"
        return self._set_operation(other, operation=operation, keyword=keyword, check=check)

    def _set_operation(
        self,
        other: "LazyFrame",
        *,
        operation: str,
        keyword: str,
        check: bool,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        if isinstance(other, LazyFrame):
            if getattr(self.client, "transport", "subprocess") == "native":
                frame = LazyFrame.from_sql(
                    f"SELECT * FROM __sl_left {keyword} SELECT * FROM __sl_right",
                    self.client, relations={"__sl_left": self, "__sl_right": other},
                    resources=self.resources, resource_limits=_predicate_limits(self, other),
                )
                if self.source._session is not None:
                    from .session import _session_frame
                    frame = _session_frame(self.source._session, frame)
                return frame
            from ._relational_sql import render_frame

            left = render_frame(self, set_side="left")
            right = render_frame(other, set_side="right")
            if left is not None and right is not None:
                frame = LazyFrame.from_sql(
                    statement=f"{left} {keyword} {right}",
                    client=self.client,
                    source_bindings=(*self._declared_sources(), *other._declared_sources()),
                    resources=self.resources, resource_limits=_predicate_limits(self, other),
                )
                if self.source._session is not None:
                    from .session import _session_frame
                    frame = _session_frame(self.source._session, frame)
                return frame
            target = f"{self.operation_summary};{other.operation_summary}"
        else:
            target = str(other)
        return self._unsupported_operation(operation, target, check=check)

    def _unsupported_operation(
        self,
        operation: str,
        target_ref: str | None = None,
        *,
        check: bool,
    ) -> UnsupportedWorkflowOperationReport:
        operation = self._native_vortex_blocker_operation(operation, target_ref)
        envelope = self.client.workflow_unsupported_plan(
            operation,
            self.operation_summary,
            target_ref,
            check=check,
        )
        return UnsupportedWorkflowOperationReport(
            workflow=self,
            operation=operation,
            envelope=envelope,
        )

    def _native_vortex_blocker_operation(self, operation: str, target_ref: str | None) -> str:
        if self.source.source_format != "vortex":
            return operation
        normalized = operation.replace("_", "-")
        if normalized.startswith("native-vortex-"):
            return normalized
        if normalized in {
            "write-vortex",
            "write-parquet",
            "write-arrow-ipc",
            "write-arrow",
            "write-ipc",
            "write-avro",
            "write-orc",
            "write-jsonl",
            "write-csv",
            "fanout",
        }:
            return "native-vortex-sink"
        if normalized in {"join", "merge"} or any(
            op.kind == "join" for op in self.operations
        ):
            return "native-vortex-join"
        if normalized in {"aggregate", "aggregation", "agg", "group-by", "groupby"} or any(
            op.kind in {"aggregate", "group_by"} for op in self.operations
        ):
            return "native-vortex-aggregate"
        if normalized in {"nlargest", "nsmallest"} or _workflow_has_top_n_shape(
            self.operations
        ):
            return "native-vortex-top-n"
        if normalized in {"astype", "cast", "try-cast"} or any(
            op.kind == "with_column"
            and any(_sql_text_looks_like_cast(value) for value in op.values)
            for op in self.operations
        ):
            return "native-vortex-cast"
        if target_ref is not None and _sql_text_looks_like_cast(target_ref):
            return "native-vortex-cast"
        if any(
            op.kind == "filter" and _sql_filter_looks_like_substring_contains(op.values[0])
            for op in self.operations
        ):
            return "native-vortex-string-contains"
        return operation

    def _explicit_set_operation_projection_columns(self) -> tuple[str, ...] | None:
        projection: tuple[str, ...] | None = None
        for operation in self.operations:
            if operation.kind == "filter":
                continue
            if operation.kind == "select" and projection is None:
                if any(not _is_sql_identifier(column) for column in operation.values):
                    return None
                projection = operation.values
                continue
            return None
        return projection

    def _can_append_sort(self, columns: tuple[str, ...]) -> bool:
        return bool(columns) and len(set(columns)) == len(columns) and self._can_pass_relation()

    def _can_append_having(self) -> bool:
        return bool(self.operations and self.operations[-1].kind == "aggregate") and self._can_pass_relation()

    def _unary_projection_columns(self) -> tuple[str, ...] | None:
        from ._workflow_stages import visible_columns

        if not (self.source.relation is not None or _is_declared_local_source(self.source)
                or self.source.source_format in {"vortex", "memory"}):
            return None
        return visible_columns(self) or ("*",)

    def _declared_projection_columns(
        self,
        *,
        allowed_operations: set[str] | None = None,
    ) -> tuple[str, ...] | None:
        if not self.source.schema:
            return None
        declared_columns = tuple(name for name, _dtype in self.source.schema)
        if not declared_columns or any(not _is_sql_identifier(name) for name in declared_columns):
            return None
        projection_columns = declared_columns
        for operation in self.operations:
            if operation.kind == "select":
                if any(not _is_sql_identifier(value) for value in operation.values):
                    return None
                projection_columns = operation.values
            elif operation.kind == "set_index":
                continue
            elif allowed_operations is not None and operation.kind in allowed_operations:
                continue
            else:
                return None
        return projection_columns

    def _bounded_materialization_report(
        self,
        *,
        limit: int | None,
        check: bool,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        max_parallelism: int | None = None,
        resources: ExecutionResources | None = None,
    ) -> Result | UnsupportedWorkflowOperationReport:
        allocation = resolve_resources(
            memory_gb=memory_gb, memory_bytes=memory_bytes,
            max_parallelism=max_parallelism, resources=resources,
            inherited=self.resources, limits=self.resource_limits,
        )
        if limit is not None:
            _validate_positive_row_count("materialization limit", limit)
        report = self.collect(limit=limit, check=check, resources=allocation)
        if isinstance(report, UnsupportedWorkflowOperationReport):
            return report
        if report.status != "success":
            return UnsupportedWorkflowOperationReport(report.workflow, "collect", report.envelope)
        return report

    def _declared_sources(self) -> tuple[WorkflowSource, ...]:
        root = self.source.relation.source_bindings if self.source.relation is not None else (self.source,)
        sources = list(root)
        for operation in self.operations:
            # The rendered join and the retained stage must declare the same
            # input. The staged binder names it locally, while standalone SQL
            # refers to the retained frame by its own identifier.
            if operation.right_frame is not None and getattr(self.client, "transport", None) == "native":
                sources.append(operation.right_frame._bound_relation_source())
            sources.extend(operation.source_bindings)
        return tuple(sources)

    def _bound_relation_source(self) -> WorkflowSource:
        # The retained frame keeps this opaque, process-local identifier unique.
        # It is resolved as a relation by Rust and is never a filesystem path.
        return WorkflowSource("relation", f"__sl_expression_{id(self):x}", _bound_frame=self)

    def _relation_statement(self) -> str | None:
        """Render this complete input, including its order and limits, without I/O."""
        from ._relational_sql import render_frame
        return render_frame(self)


@dataclass(frozen=True, slots=True)
class GroupedLazyFrame:
    """Grouped lazy workflow handle for scoped aggregation and blockers."""

    workflow: LazyFrame
    columns: tuple[str, ...]
    source_bindings: tuple[WorkflowSource, ...] = ()
    resource_limits: ExecutionResourceLimits | None = None
    grouping_clause: str | None = None

    @property
    def operation_summary(self) -> str:
        """Return the grouped workflow summary."""

        return f"{self.workflow.operation_summary} -> group_by({self.grouping_clause or ','.join(self.columns)})"

    def agg(
        self,
        *expressions: object,
        check: bool = False,
        **named_expressions: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped grouped aggregate workflow when admitted."""

        from . import _reductions
        return _reductions.aggregate(self.workflow, expressions, named_expressions, check=check, grouped=self)

    def aggregate(
        self,
        *expressions: object,
        check: bool = False,
        **named_expressions: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Alias for grouped `agg`."""

        return self.agg(*expressions, check=check, **named_expressions)

    def count(
        self,
        *,
        alias: object = "rows",
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a grouped `count(*)` workflow using a familiar aggregation shortcut."""

        from . import _reductions
        return self.agg(**{_normalize_output_column_name(alias): _reductions.count_all("count(*)")}, check=check)


def _grouping_frame(frame: LazyFrame, kind: str, units: tuple[object, ...], *, distinct: bool = False) -> GroupedLazyFrame:
    if not isinstance(distinct, bool):
        raise TypeError("distinct must be a Boolean")
    if kind == "GROUPING SETS" and not units:
        raise ValueError("grouping_sets requires at least one set; use [] for the total")
    keys: list[str] = []
    rendered: list[str] = []
    for unit in units:
        values = (unit,) if isinstance(unit, (str, ColumnExpression)) else tuple(unit)
        normalized = tuple(dict.fromkeys(_normalize_columns(values))) if values else ()
        keys.extend(name for name in normalized if name not in keys)
        rendered.append("(" + ",".join(normalized) + ")" if kind == "GROUPING SETS" or len(normalized) != 1 else normalized[0])
    clause = ("DISTINCT " if distinct else "") + f"{kind}({','.join(rendered)})"
    return GroupedLazyFrame(frame, tuple(keys), _predicate_sources(units), _predicate_limits(units), clause)


def read_vortex(
    uri: str | os.PathLike[str],
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    **client_config: object,
) -> LazyFrame:
    """Declare a lazy native Vortex source."""

    return _read_source(
        "vortex",
        uri,
        schema=schema,
        client=client,
        engine_mode=engine_mode,
        **client_config,
    )


def plan_transform(
    function: object | None = None,
    *,
    name: object | None = None,
) -> object:
    """Declare a workflow-level transform admitted by `LazyFrame.pipe(...)`.

    The wrapped callable runs only during lazy plan construction. It must
    return a `LazyFrame`; data execution remains inside ShardLoom's terminal
    Vortex-prepared/native routes.
    """

    if function is None:

        def decorator(candidate: object) -> WorkflowPlanTransform:
            return plan_transform(candidate, name=name)  # type: ignore[return-value]

        return decorator
    if not callable(function):
        raise TypeError("plan_transform requires a callable")
    default_name = getattr(function, "__name__", "plan_transform")
    transform_name = _normalize_plan_transform_name(
        default_name if name is None else name,
    )
    return WorkflowPlanTransform(transform_name, function)


def column_transform(
    columns: Mapping[str, object] | Sequence[tuple[object, object]] | None = None,
    **named_expressions: object,
) -> WorkflowColumnTransform:
    """Declare scoped column rewrites for `map`, `applymap`, or `transform`.

    The wrapper is declarative. It does not execute Python row/cell functions;
    terminal execution still lowers through ShardLoom's native/prepared routes.
    """

    return WorkflowColumnTransform(
        _normalize_named_projection_items(
            "column_transform",
            columns,
            named_expressions,
        )
    )


def row_transform(
    columns: Mapping[str, object] | Sequence[tuple[object, object]] | None = None,
    **named_expressions: object,
) -> WorkflowRowTransform:
    """Declare scoped row-shaped rewrites for `map_rows`.

    The wrapper is declarative and may reference columns through ShardLoom
    expressions. It does not execute Python row functions; terminal execution
    still lowers through native/prepared Vortex expression-project routes.
    """

    return WorkflowRowTransform(
        _normalize_named_projection_items(
            "row_transform",
            columns,
            named_expressions,
        )
    )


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
    return ColumnExpression(f"{source_column} * 2", _predicate_sources(column), resource_limits=_predicate_limits(column))


def fixture_double_i64(column: object) -> ColumnExpression:
    """Return the admitted `sl_fixture_double_i64` typed scalar UDF expression."""

    return typed_scalar_udf("sl_fixture_double_i64", column)


def col(name: object) -> ColumnExpression:
    """Return a scoped column expression for local ShardLoom predicates."""

    name = _normalize_expression_column(name)
    return _deferred.attach(ColumnExpression(name), _deferred.column(name))


def outer(column: object) -> ColumnExpression:
    """Return the reserved outer-row column expression for correlated source predicates."""

    return ColumnExpression(f"outer.{_normalize_output_column_name(column)}")


def scalar_subquery(source: LazyFrame) -> ColumnExpression:
    """Declare a scalar query expression without executing its source.

    A scalar subquery with zero rows yields NULL, one row yields its value, and
    multiple rows produce the native engine's cardinality error. Source binding
    and type admission are validated by the native engine.
    """

    if not isinstance(source, LazyFrame):
        raise TypeError("scalar_subquery requires a LazyFrame")
    statement = (f"SELECT * FROM {source._bound_relation_source().uri}"
                 if source.client.transport == "native" else source._relation_statement())
    if statement is None or not statement.strip():
        raise ValueError("scalar_subquery source has no native relational declaration")
    return ColumnExpression(f"({statement})", _predicate_sources(source), resource_limits=_predicate_limits(source))


def interval_days(value: object) -> IntervalLiteral:
    """Return a scoped `INTERVAL '<n>' DAY` literal."""

    return _interval_literal(value, "DAY")


def interval_hours(value: object) -> IntervalLiteral:
    """Return a scoped `INTERVAL '<n>' HOUR` literal."""

    return _interval_literal(value, "HOUR")


def interval_minutes(value: object) -> IntervalLiteral:
    """Return a scoped `INTERVAL '<n>' MINUTE` literal."""

    return _interval_literal(value, "MINUTE")


def interval_seconds(value: object) -> IntervalLiteral:
    """Return a scoped `INTERVAL '<n>' SECOND` literal."""

    return _interval_literal(value, "SECOND")


def row_in(columns: object, rows: object) -> PredicateExpression:
    """Return a scoped bounded row-value `IN ((...),...)` predicate."""

    from ._subquery_predicates import _row_value_in_predicate
    return _row_value_in_predicate(columns, rows, negated=False)


def row_not_in(columns: object, rows: object) -> PredicateExpression:
    """Return a scoped bounded row-value `NOT IN ((...),...)` predicate."""

    from ._subquery_predicates import _row_value_in_predicate
    return _row_value_in_predicate(columns, rows, negated=True)


def row_in_source(
    columns: object,
    source: object,
    source_columns: object,
    *,
    source_alias: object | None = None,
    where: object | None = None,
    group_by: object | None = None,
    having: object | None = None,
    order_by: object | None = None,
    descending: bool = False,
    limit: int | None = None,
) -> PredicateExpression:
    """Return a scoped bounded row-value local-source `IN (SELECT ...)` predicate."""

    from ._subquery_predicates import _row_value_in_source_predicate
    return _row_value_in_source_predicate(
        columns,
        source,
        source_columns,
        source_alias=source_alias,
        where=where,
        group_by=group_by,
        having=having,
        order_by=order_by,
        descending=descending,
        limit=limit,
        negated=False,
    )


def row_not_in_source(
    columns: object,
    source: object,
    source_columns: object,
    *,
    source_alias: object | None = None,
    where: object | None = None,
    group_by: object | None = None,
    having: object | None = None,
    order_by: object | None = None,
    descending: bool = False,
    limit: int | None = None,
) -> PredicateExpression:
    """Return a scoped bounded row-value local-source `NOT IN (SELECT ...)` predicate."""

    from ._subquery_predicates import _row_value_in_source_predicate
    return _row_value_in_source_predicate(
        columns,
        source,
        source_columns,
        source_alias=source_alias,
        where=where,
        group_by=group_by,
        having=having,
        order_by=order_by,
        descending=descending,
        limit=limit,
        negated=True,
    )


def any_source(
    column: object,
    comparison: object,
    source: object,
    source_column: object,
    *,
    source_alias: object | None = None,
    where: object | None = None,
    group_by: object | None = None,
    having: object | None = None,
    order_by: object | None = None,
    descending: bool = False,
    limit: int | None = None,
) -> PredicateExpression:
    """Return a scoped bounded local-source `ANY (SELECT ...)` predicate."""

    from ._subquery_predicates import _quantified_source_predicate
    return _quantified_source_predicate(
        _normalize_expression_column(column),
        comparison,
        "ANY",
        source,
        source_column,
        source_alias=source_alias,
        where=where,
        group_by=group_by,
        having=having,
        order_by=order_by,
        descending=descending,
        limit=limit,
    )


def all_source(
    column: object,
    comparison: object,
    source: object,
    source_column: object,
    *,
    source_alias: object | None = None,
    where: object | None = None,
    group_by: object | None = None,
    having: object | None = None,
    order_by: object | None = None,
    descending: bool = False,
    limit: int | None = None,
) -> PredicateExpression:
    """Return a scoped bounded local-source `ALL (SELECT ...)` predicate."""

    from ._subquery_predicates import _quantified_source_predicate
    return _quantified_source_predicate(
        _normalize_expression_column(column),
        comparison,
        "ALL",
        source,
        source_column,
        source_alias=source_alias,
        where=where,
        group_by=group_by,
        having=having,
        order_by=order_by,
        descending=descending,
        limit=limit,
    )


def exists_source(
    source: object,
    *,
    source_alias: object | None = None,
    select: object = "*",
    where: object | None = None,
    group_by: object | None = None,
    having: object | None = None,
    order_by: object | None = None,
    descending: bool = False,
    limit: int | None = None,
) -> PredicateExpression:
    """Return a scoped local-source `EXISTS (SELECT ... FROM ...)` predicate."""

    from ._subquery_predicates import _exists_source_predicate
    return _exists_source_predicate(
        source,
        source_alias=source_alias,
        select=select,
        where=where,
        group_by=group_by,
        having=having,
        order_by=order_by,
        descending=descending,
        limit=limit,
        negated=False,
    )


def not_exists_source(
    source: object,
    *,
    source_alias: object | None = None,
    select: object = "*",
    where: object | None = None,
    group_by: object | None = None,
    having: object | None = None,
    order_by: object | None = None,
    descending: bool = False,
    limit: int | None = None,
) -> PredicateExpression:
    """Return a scoped local-source `NOT EXISTS (SELECT ... FROM ...)` predicate."""

    from ._subquery_predicates import _exists_source_predicate
    return _exists_source_predicate(
        source,
        source_alias=source_alias,
        select=select,
        where=where,
        group_by=group_by,
        having=having,
        order_by=order_by,
        descending=descending,
        limit=limit,
        negated=True,
    )


def row_number(
    *,
    order_by: object = None,
    partition_by: object | None = None,
    descending: bool = False,
    alias: object = "row_number",
) -> WindowExpression | ColumnExpression:
    """Return a scoped `ROW_NUMBER() OVER (...) AS alias` expression."""

    return _ranking_window_expression(
        "ROW_NUMBER",
        order_by=order_by,
        partition_by=partition_by,
        descending=descending,
        alias=alias,
    )


def rank(
    *,
    order_by: object = None,
    partition_by: object | None = None,
    descending: bool = False,
    alias: object = "rank",
) -> WindowExpression | ColumnExpression:
    """Return a scoped `RANK() OVER (...) AS alias` expression."""

    return _ranking_window_expression(
        "RANK",
        order_by=order_by,
        partition_by=partition_by,
        descending=descending,
        alias=alias,
    )


def dense_rank(
    *,
    order_by: object = None,
    partition_by: object | None = None,
    descending: bool = False,
    alias: object = "dense_rank",
) -> WindowExpression | ColumnExpression:
    """Return a scoped `DENSE_RANK() OVER (...) AS alias` expression."""

    return _ranking_window_expression(
        "DENSE_RANK",
        order_by=order_by,
        partition_by=partition_by,
        descending=descending,
        alias=alias,
    )


def _ranking_window_expression(
    function_name: str,
    *,
    order_by: object,
    partition_by: object | None,
    descending: bool,
    alias: object,
) -> WindowExpression | ColumnExpression:
    """Return a scoped ranking window expression."""

    if order_by is None:
        if partition_by is not None or descending or alias != function_name.lower():
            raise ValueError("ranking options require order_by; otherwise use over(WindowSpec).alias(name)")
        return ColumnExpression(f"{function_name}()")
    order_columns = _normalize_columns((order_by,))
    partition_columns = _normalize_optional_columns(partition_by)
    direction = "DESC" if descending else "ASC"
    order_clause = ",".join(f"{column} {direction}" for column in order_columns)
    partition_clause = (
        "" if not partition_columns else f"PARTITION BY {','.join(partition_columns)} "
    )
    output_alias = _normalize_output_column_name(alias)
    return WindowExpression(
        f"{function_name}() OVER ({partition_clause}ORDER BY {order_clause}) AS {output_alias}",
        _predicate_sources(order_by, partition_by),
        resource_limits=_predicate_limits(order_by, partition_by),
    )


def case_when(predicate: object, then_value: object, else_value: object) -> ColumnExpression:
    """Return a scoped single-branch `CASE WHEN` computed-column expression."""

    then_branch = _sql_case_branch(then_value)
    else_branch = _sql_case_branch(else_value)
    return ColumnExpression(
        f"CASE WHEN {_predicate_sql(predicate)} THEN {then_branch} ELSE {else_branch} END",
        _predicate_sources(predicate, then_value, else_value),
        resource_limits=_predicate_limits(predicate, then_value, else_value),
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


def length(column_expression: object) -> ColumnExpression:
    """Return a scoped `LENGTH(column)` UTF-8 length expression."""

    if not isinstance(column_expression, ColumnExpression):
        raise TypeError("length requires a shardloom column expression")
    return column_expression.length()


def concat(*parts: object) -> ColumnExpression:
    """Return a scoped `CONCAT(column-or-string-literal, ...)` expression."""

    if len(parts) < 2:
        raise ValueError("concat requires at least two arguments")
    sql_parts: list[str] = []
    has_source_column = False
    for index, part in enumerate(parts):
        sql, is_source_column = _sql_string_function_text_arg(
            part, f"concat argument {index + 1}"
        )
        sql_parts.append(sql)
        has_source_column = has_source_column or is_source_column
    if not has_source_column:
        raise ValueError("concat requires at least one shardloom column expression")
    return ColumnExpression(f"CONCAT({', '.join(sql_parts)})", _predicate_sources(parts), resource_limits=_predicate_limits(parts))


def substr(column_expression: object, start: object, length: object) -> ColumnExpression:
    """Return a scoped 1-based `SUBSTR(column, start, length)` expression."""

    if not isinstance(column_expression, ColumnExpression):
        raise TypeError("substr requires a shardloom column expression")
    return column_expression.substr(start, length)


def substring(column_expression: object, start: object, length: object) -> ColumnExpression:
    """Alias for `substr(...)`."""

    return substr(column_expression, start, length)


def left(column_expression: object, count: object) -> ColumnExpression:
    """Return a scoped `LEFT(column, count)` UTF-8 expression."""

    if not isinstance(column_expression, ColumnExpression):
        raise TypeError("left requires a shardloom column expression")
    return column_expression.left(count)


def right(column_expression: object, count: object) -> ColumnExpression:
    """Return a scoped `RIGHT(column, count)` UTF-8 expression."""

    if not isinstance(column_expression, ColumnExpression):
        raise TypeError("right requires a shardloom column expression")
    return column_expression.right(count)


def replace(column_expression: object, needle: object, replacement: object) -> ColumnExpression:
    """Return a scoped `REPLACE(column, needle, replacement)` expression."""

    if not isinstance(column_expression, ColumnExpression):
        raise TypeError("replace requires a shardloom column expression")
    return column_expression.replace(needle, replacement)


def unhex(column_expression: object) -> ColumnExpression:
    """Return a scoped `UNHEX(column)` binary helper projection expression."""

    if not isinstance(column_expression, ColumnExpression):
        raise TypeError("unhex requires a shardloom column expression")
    return column_expression.unhex()


def from_base64(column_expression: object) -> ColumnExpression:
    """Return a scoped `FROM_BASE64(column)` binary helper projection expression."""

    if not isinstance(column_expression, ColumnExpression):
        raise TypeError("from_base64 requires a shardloom column expression")
    return column_expression.from_base64()


def byte_length(column_expression: object) -> ColumnExpression:
    """Return a scoped `BYTE_LENGTH(<binary-expression>)` byte-count expression."""

    if not isinstance(column_expression, ColumnExpression):
        raise TypeError("byte_length requires a shardloom column expression")
    return column_expression.byte_length()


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


def column(name: object) -> ColumnExpression:
    """Alias for `col(...)`."""

    return col(name)


def read(
    uri: str | os.PathLike[str],
    *,
    input_format: str | None = None,
    schema: Mapping[str, object] | None = None,
    snapshot_id: int | None = None,
    version: int | None = None,
    instant: str | None = None,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    **client_config: object,
) -> LazyFrame:
    """Declare a lazy local source, with an explicit format for folders or manifests.

    Omit ``input_format`` to infer the adapter from a file extension. Use
    ``input_format="jsonl"`` for JSON Lines collections whose path does not
    declare record framing. Local table sources require an explicit format:
    ``iceberg`` binds a metadata JSON file with optional ``snapshot_id``;
    ``delta`` binds a table root with optional ``version``; ``hudi`` binds a
    table root with optional completed write ``instant``. Without a selector,
    query admission freezes the current table state. Source declaration does
    not read data.
    """

    source_kind = _source_kind_from_path(uri) if input_format is None else input_format
    source_kind = source_kind.strip().lower().replace("_", "-")
    if source_kind in _TABLE_SELECTORS:
        selectors = {"snapshot_id": snapshot_id, "version": version, "instant": instant}
        expected = _TABLE_SELECTORS[source_kind]
        if schema is not None:
            raise ValueError("table sources use their authoritative schema; schema= is unsupported")
        if any(value is not None and name != expected for name, value in selectors.items()):
            raise ValueError(f"{source_kind} sources accept only {expected}= as a snapshot selector")
        selected = selectors[expected]
        if expected == "snapshot_id" and selected is not None:
            if isinstance(selected, bool) or not isinstance(selected, int):
                raise TypeError("snapshot_id must be an integer")
            if selected < -(1 << 63) or selected >= (1 << 63):
                raise ValueError("snapshot_id must fit in a signed 64-bit integer")
        if expected == "version" and selected is not None:
            if isinstance(selected, bool) or not isinstance(selected, int):
                raise TypeError("version must be an integer")
            if selected < 0 or selected >= (1 << 64):
                raise ValueError("version must fit in an unsigned 64-bit integer")
        if expected == "instant" and selected is not None:
            if not isinstance(selected, str):
                raise TypeError("instant must be a string")
            if not selected or len(selected) > 32 or not selected.isascii() or not selected.isdigit():
                raise ValueError("instant must contain 1 to 32 ASCII digits")
        table_snapshot = () if selected is None else ((expected, selected),)
    else:
        if any(value is not None for value in (snapshot_id, version, instant)):
            raise ValueError("snapshot selectors require input_format='iceberg', 'delta', or 'hudi'")
        table_snapshot = ()
    if source_kind == "vortex":
        return read_vortex(
            uri,
            schema=schema,
            client=client,
            engine_mode=engine_mode,
            **client_config,
        )
    return _read_source(
        source_kind,
        uri,
        schema=schema,
        client=client,
        engine_mode=engine_mode,
        table_snapshot=table_snapshot,
        **client_config,
    )


def read_csv(
    uri: str | os.PathLike[str],
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    **client_config: object,
) -> LazyFrame:
    """Declare a lazy CSV source; no source data is loaded by this call."""

    return _read_source(
        "csv",
        uri,
        schema=schema,
        client=client,
        engine_mode=engine_mode,
        **client_config,
    )


def read_tsv(
    uri: str | os.PathLike[str],
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    **client_config: object,
) -> LazyFrame:
    """Declare a lazy quoted TAB-delimited source; no source data is loaded by this call."""

    return _read_source(
        "tsv",
        uri,
        schema=schema,
        client=client,
        engine_mode=engine_mode,
        **client_config,
    )


def read_json(
    uri: str | os.PathLike[str],
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    **client_config: object,
) -> LazyFrame:
    """Declare a lazy flat JSON, JSONL, or NDJSON source without loading data."""

    return _read_source(
        "json",
        uri,
        schema=schema,
        client=client,
        engine_mode=engine_mode,
        **client_config,
    )


def read_parquet(
    uri: str | os.PathLike[str],
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    **client_config: object,
) -> LazyFrame:
    """Declare a lazy Parquet source without loading data.

    On execution, supported local workflows read the original file through
    ShardLoom's shared native source owner. A build with `universal-format-io` is required;
    other builds report that the Parquet reader is unavailable.
    """

    return _read_source(
        "parquet",
        uri,
        schema=schema,
        client=client,
        engine_mode=engine_mode,
        **client_config,
    )


def read_arrow_ipc(
    uri: str | os.PathLike[str],
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    **client_config: object,
) -> LazyFrame:
    """Declare a lazy local Arrow IPC file or stream source without loading data.

    On execution, supported local workflows read the original file through
    ShardLoom's shared native source owner. A build with `universal-format-io` is required;
    other builds report that the Arrow IPC reader is unavailable. This reader
    accepts local files, not in-memory Arrow tables.
    """

    return _read_source(
        "arrow-ipc",
        uri,
        schema=schema,
        client=client,
        engine_mode=engine_mode,
        **client_config,
    )


def read_avro(
    uri: str | os.PathLike[str],
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    **client_config: object,
) -> LazyFrame:
    """Declare a lazy Avro source without loading data.

    On execution, supported local workflows read the original file through
    ShardLoom's shared native source owner. A build with `universal-format-io` is required;
    other builds report that the Avro reader is unavailable. The embedded schema
    must be representable; general Avro schema evolution is unsupported.
    """

    return _read_source(
        "avro",
        uri,
        schema=schema,
        client=client,
        engine_mode=engine_mode,
        **client_config,
    )


def read_orc(
    uri: str | os.PathLike[str],
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    **client_config: object,
) -> LazyFrame:
    """Declare a lazy ORC source without loading data.

    On execution, supported local workflows read the original file through
    ShardLoom's shared native source owner. A build with `universal-format-io` is required;
    other builds report that the ORC reader is unavailable. The embedded schema
    and compression must be supported by the local adapter.
    """

    return _read_source(
        "orc",
        uri,
        schema=schema,
        client=client,
        engine_mode=engine_mode,
        **client_config,
    )


def from_batches(
    batches: object, *, schema: Mapping[str, object],
    streaming: bool = False, client: ShardLoomClient | None = None, **client_config: object,
) -> LazyFrame:
    """Declare native input in batches of up to 2,048 rows.

    Each batch is a sequence of row mappings. Schema is explicit and supports
    exact numeric widths, decimal, binary, temporal and nested native types.
    Input is pulled at execution;
    pass a factory for repeated calls, or an iterable for one execution. Total
    input has no fixed batch-count or field-count ceiling. Schema metadata and
    native payloads share the query memory grant; each transport frame remains
    bounded. The default resident mode retains all native input under that grant.
    ``streaming=True`` admits distinct finite batch sources through
    filters/projections, sorting, aggregation, joins, analytic windows, set
    operations, dynamic pivot and limits, alongside ordinary file or resident
    sources. Existing unary stages also compose:
    distinct, deduplication, duplicate masks, tail, sampling, scalar rewrites,
    melt, explode and rolling.
    Incremental results, bounded small collection and all eight existing local
    writers (Vortex, Parquet, Arrow IPC, Avro, ORC, JSON, JSONL and CSV) are
    admitted under each writer's existing type, fidelity and feature limits. A
    single output streams directly. Multiple outputs consume each producer once
    and execute the plan once, then use credited native result replay under the
    same memory grant and explicit spill policy. This is distinct from
    repeated-source replay. All producers must end, and all writers and owned
    spill cleanup must succeed before publication. Local multi-file publication
    is not group-atomic and retains existing partial-publication diagnostics.
    Limits drain and validate every source. Stateful work shares the query grant;
    ordering, aggregation, joins, windows, pivot, distinct set membership and
    relational distinct/deduplication/duplicate-mask state can use explicit
    native spill. Future-dependent duplicate masks can spill row identities.
    Unknown-bound fractional sampling without replacement and fixed/fractional
    sampling with replacement can spill their weighted or unweighted populations.
    Relational IN, EXISTS and quantified ANY/ALL subquery membership/index state
    can also use explicit native spill, including correlated parameters. These
    state owners are separate from source and result replay. Fixed-count and
    known-bound fractional sampling without replacement remain resident under
    credits. Oversized unsupported state fails explicitly.
    Unsupported operator families reject before consumption. A factory is still
    required for repeated executions.
    Results remain provisional until every producer ends and final validation
    succeeds.
    """
    from . import _memory_sources
    return _memory_sources.from_batches(
        batches, schema=schema, streaming=streaming, client=client, **client_config,
    )


def from_rows(
    rows: Sequence[Mapping[str, object]],
    *,
    client: ShardLoomClient | None = None,
    schema: Mapping[str, object] | None = None,
    **client_config: object,
) -> LazyFrame:
    """Declare native rows; use an explicit schema for rich types or empty columns."""
    resolved_client, resources, resource_limits = _source_configuration(client, client_config, required=True)

    from ._memory_sources import _memory_rows_source
    return _memory_rows_source(
        rows,
        client=resolved_client,
        schema=schema,
        resources=resources,
        resource_limits=resource_limits,
    )


def literal_table(
    rows: Sequence[Mapping[str, object]],
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    **client_config: object,
) -> LazyFrame:
    """Declare a literal table for the shared native engine."""

    return from_rows(
        rows,
        schema=schema,
        client=client,
        **client_config,
    )


def dataframe_source_free_projection(
    *expressions: object,
    client: ShardLoomClient | None = None,
    **client_config: object,
) -> LazyFrame:
    """Create a scoped one-row DataFrame-style literal projection.

    Literal values become typed native input. Later expressions and output
    use the same native engine as file-backed DataFrame workflows.
    """
    from ._memory_sources import _dataframe_source_free_projection_row, _memory_rows_source
    resolved_client, resources, resource_limits = _source_configuration(client, client_config, required=True)

    return _memory_rows_source(
        [_dataframe_source_free_projection_row(expressions)],
        client=resolved_client,
        resources=resources,
        resource_limits=resource_limits,
    )


def dataframe_generated_with_column(
    name: object,
    expression: object,
    *,
    client: ShardLoomClient | None = None,
    **client_config: object,
) -> LazyFrame:
    """Create a scoped one-row generated DataFrame with one literal column.

    This admits the narrow source-free `with_column` helper advertised by the
    generated-output capability matrix. It is not broad DataFrame expression
    execution; source-backed native rows and range expressions still use
    `from_rows(...).with_column(...)` and `range(...).with_column(...)`.
    """
    resolved_client, resources, resource_limits = _source_configuration(client, client_config, required=True)

    column = _require_non_empty("generated DataFrame column name", name)
    literal = _generated_literal_expression(expression)
    from ._memory_sources import _memory_rows_source
    return _memory_rows_source(
        [{column: literal}],
        client=resolved_client,
        resources=resources,
        resource_limits=resource_limits,
    )


def range(
    start: int,
    end: int,
    *,
    step: int = 1,
    column: str = "value",
    client: ShardLoomClient | None = None,
    **client_config: object,
) -> LazyFrame:
    """Declare a native integer input with an exclusive end for the shared engine."""
    from ._memory_sources import _native_memory_frame
    resolved_client, resources, resource_limits = _source_configuration(client, client_config, required=False)

    normalized_start = _require_range_int("start", start)
    normalized_end = _require_range_int("end", end)
    normalized_step = _require_range_int("step", step)
    if normalized_step == 0:
        raise ValueError("range step must not be zero")
    normalized_column = _require_non_empty("range column", column)
    return _native_memory_frame(
        {"kind": "range", "start": normalized_start, "end": normalized_end,
         "step": normalized_step, "column": normalized_column, "inclusive": False},
        schema=((normalized_column, "int64"),),
        client=resolved_client,
        resources=resources,
        resource_limits=resource_limits,
    )


def sequence(
    start: int,
    end: int,
    *,
    step: int = 1,
    column: str = "value",
    client: ShardLoomClient | None = None,
    **client_config: object,
) -> LazyFrame:
    """Alias for the native integer range, including its exclusive end."""

    return range(start, end, step=step, column=column, client=client, **client_config)


def sql_values(
    values_clause: object,
    *,
    client: ShardLoomClient | None = None,
    **client_config: object,
) -> LazyFrame:
    """Declare SQL VALUES for the shared native engine."""
    resolved_client, resources, resource_limits = _source_configuration(client, client_config, required=False)

    statement = _require_non_empty("SQL VALUES clause", values_clause)
    return LazyFrame.from_sql(
        statement=statement,
        client=resolved_client,
        resources=resources,
        resource_limits=resource_limits,
    )


def sql_literal_select(
    expression: object,
    *,
    client: ShardLoomClient | None = None,
    **client_config: object,
) -> LazyFrame:
    """Declare a source-free SQL projection for the shared native engine."""
    resolved_client, resources, resource_limits = _source_configuration(client, client_config, required=False)

    statement = _require_non_empty("SQL literal SELECT expression", expression)
    return LazyFrame.from_sql(
        statement=statement,
        client=resolved_client,
        resources=resources,
        resource_limits=resource_limits,
    )


def sql(
    statement: object,
    *,
    input: str | os.PathLike[str] | None = None,
    input_format: str | None = None,
    client: ShardLoomClient | None = None,
    parameters: Mapping[str, object] | None = None,
    relations: Mapping[str, LazyFrame] | None = None,
    **client_config: object,
) -> LazyFrame:
    """Create a scoped SQL workflow over currently admitted ShardLoom SQL paths."""
    resolved_client, resources, resource_limits = _source_configuration(client, client_config, required=False)

    input_uri, normalized_input_format = _normalize_sql_workflow_input(
        input,
        input_format,
    )
    return LazyFrame.from_sql(
        statement=_require_non_empty("SQL statement", statement),
        client=resolved_client,
        input_uri=input_uri,
        input_format=normalized_input_format,
        parameters=parameters, relations=relations,
        resources=resources,
        resource_limits=resource_limits,
    )


def _normalize_sql_workflow_input(
    input_ref: str | os.PathLike[str] | None,
    input_format: str | None,
) -> tuple[str | None, str | None]:
    """Normalize optional input binding for SQL workflows."""

    if input_ref is None:
        if input_format is not None:
            raise ValueError("input_format requires input")
        return None, None
    input_uri = _require_non_empty("SQL input", os.fspath(input_ref))
    if input_format is None:
        inferred = _source_format_for_sql_input_ref(input_uri)
        if inferred is None:
            raise ValueError(
                "input_format is required when SQL input format cannot be inferred"
            )
        return input_uri, inferred
    normalized = input_format.strip().lower().replace("_", "-")
    admitted_formats = set(SUPPORTED_SOURCE_FORMATS) | {"jsonl", "ndjson"}
    if normalized not in admitted_formats:
        raise ValueError(
            f"input_format must be one of {tuple(sorted(admitted_formats))}; got {input_format!r}"
        )
    return input_uri, normalized


def calendar(
    start: str | date,
    end: str | date,
    *,
    column: str = "date",
    include_parts: bool = True,
    client: ShardLoomClient | None = None,
    **client_config: object,
) -> LazyFrame:
    """Create a scoped source-free calendar/date dimension for local output.

    Dates are generated in Python with an inclusive `start` and exclusive `end`,
    mirroring `range(start, end)`. ShardLoom writes the generated data to the
    selected local output. No input dataset is read, so the execution details
    contain no source-read validation report.
    """

    resolved_client, resources, resource_limits = _source_configuration(client, client_config, required=True)
    start_date = _normalize_date("calendar start", start)
    end_date = _normalize_date("calendar end", end)
    if start_date >= end_date:
        raise ValueError("calendar start must be before end")
    column_name = _require_non_empty("calendar column", column)
    rows = []
    current = start_date
    while current < end_date:
        row: dict[str, object] = {column_name: current.isoformat()}
        if include_parts:
            row.update(
                {
                    "year": current.year,
                    "month": current.month,
                    "day": current.day,
                    "day_of_week": current.isoweekday(),
                }
            )
        rows.append(row)
        current += timedelta(days=1)
    return from_rows(
        rows,
        client=resolved_client,
        resources=resources,
        resource_limits=resource_limits,
    )


def from_pandas(
    dataframe: object,
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    check: bool = False,
    **client_config: object,
) -> LazyFrame | UnsupportedWorkflowOperationReport:
    """Create a scoped generated-row source from a pandas DataFrame-like object."""
    from . import _memory_sources
    return _memory_sources.from_pandas(
        dataframe, schema=schema, client=client, engine_mode=engine_mode, check=check, **client_config,
    )


def from_vortex_ipc(
    array_message: bytes,
    *,
    dtype_message: bytes,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    **client_config: object,
) -> LazyFrame:
    """Import one IPC record for the pinned Vortex provider using native transport.

    Pass complete framed array and dtype messages as immutable bytes. Their
    combined size must not exceed 64 MiB. Intake validates the supported schema
    and encoding tree, discards wire statistics and copies into the receiving
    allocation. The resulting source can serve multiple native queries.
    """
    from . import _memory_sources
    return _memory_sources.from_vortex_ipc(
        array_message, dtype_message=dtype_message, client=client, engine_mode=engine_mode, **client_config,
    )


def from_result(
    result: object,
    *,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    **client_config: object,
) -> LazyFrame:
    """Admit completed ShardLoom data without an Arrow or row round trip in process.

    Native owners and credits are preserved by the existing native admission
    boundary. Moving a process result uses an explicit typed Python payload
    conversion; no cross-process zero-copy claim is made.
    """
    from . import _memory_sources
    return _memory_sources.from_result(result, client=client, engine_mode=engine_mode, **client_config)


def from_arrow_table(
    table: object,
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    check: bool = False,
    **client_config: object,
) -> LazyFrame | UnsupportedWorkflowOperationReport:
    """Create a source from an Arrow-compatible input or retained native result.

    Native transport preserves columnar ownership through the shared input
    adapter; subprocess transport uses the explicit bounded row conversion.
    """

    from ._memory_sources import _arrow_input_source
    return _arrow_input_source(
        table, ipc=False, schema=schema, client=client, engine_mode=engine_mode,
        check=check, client_config=client_config,
    )


def from_arrow_ipc(
    source: object,
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    check: bool = False,
    **client_config: object,
) -> LazyFrame | UnsupportedWorkflowOperationReport:
    """Import an Arrow IPC file or stream into a reusable memory source.

    Native transport copies decoded Arrow batches into the receiving allocation.
    A declared type change requests checked input conversion. Process transport
    uses the bounded row declaration. Use read_arrow_ipc for a lazy file scan.
    """

    from ._memory_sources import _arrow_input_source
    return _arrow_input_source(
        source, ipc=True, schema=schema, client=client, engine_mode=engine_mode,
        check=check, client_config=client_config,
    )


def _memory_value_type(value: object) -> str:
    if value is None or isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        if not -(1 << 63) <= value < (1 << 63):
            raise ValueError("native row integers must fit int64")
        return "int64"
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("float native row values must be finite")
        return "float64"
    if isinstance(value, str):
        return "utf8"
    raise TypeError(
        "native row values must be None, bool, int, float, or str"
    )


def _generated_literal_expression(expression: object) -> object:
    if isinstance(expression, str):
        text = expression.strip()
        if not text:
            raise ValueError("literal with_column expression must not be empty")
        if not (text.startswith("lit(") and text.endswith(")")):
            raise ValueError(
                "literal with_column currently supports only lit(...) expressions "
                "or direct Python bool/int/float literals"
            )
        inner = text[4:-1].strip()
        if not inner:
            raise ValueError("lit(...) expression must include a value")
        lowered = inner.lower()
        if lowered in {"true", "false"}:
            return lowered == "true"
        if lowered in {"null", "none"}:
            return None
        try:
            parsed = ast.literal_eval(inner)
        except (SyntaxError, ValueError) as exc:
            raise ValueError(
                "lit(...) expression must contain a bool, int, float, or quoted string"
            ) from exc
        _memory_value_type(parsed)
        return parsed
    _memory_value_type(expression)
    return expression


def _normalize_date(name: str, value: str | date) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if not isinstance(value, str):
        raise TypeError(f"{name} must be a date or ISO date string")
    text = value.strip()
    if not text:
        raise ValueError(f"{name} must not be empty")
    try:
        return date.fromisoformat(text)
    except ValueError as exc:
        raise ValueError(f"{name} must be an ISO date string like YYYY-MM-DD") from exc


def _require_range_int(name: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"range {name} must be an integer")
    return value


def _normalize_non_negative_int(name: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an integer")
    if value < 0:
        raise ValueError(f"{name} must be non-negative")
    return value


def _normalize_limit_range(count: object, offset: object) -> tuple[int, int]:
    """Validate a DataFrame LIMIT range against the native 64-bit usize bound."""

    normalized_count = _normalize_non_negative_int("limit count", count)
    normalized_offset = _normalize_non_negative_int("limit offset", offset)
    if (
        normalized_count > _NATIVE_USIZE_MAX
        or normalized_offset > _NATIVE_USIZE_MAX
        or normalized_offset > _NATIVE_USIZE_MAX - normalized_count
    ):
        raise ValueError("limit offset + count must fit in a 64-bit native usize")
    return normalized_count, normalized_offset


def _limit_operation_parts(values: Sequence[str]) -> tuple[str, str] | None:
    """Return canonical count/offset strings for one- or two-field limit ops."""

    if len(values) not in {1, 2}:
        return None
    try:
        count, offset = _normalize_limit_range(
            int(values[0]), int(values[1]) if len(values) == 2 else 0,
        )
    except (TypeError, ValueError):
        return None
    return str(count), str(offset)


def _normalize_positive_int(name: str, value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an integer")
    if value <= 0:
        raise ValueError(f"{name} must be positive")
    return value


def _first_string_field(envelope: OutputEnvelope, keys: Sequence[str]) -> str | None:
    for key in keys:
        value = envelope.field(key)
        if value is None:
            continue
        normalized = value.strip()
        if not normalized or normalized.lower() in {"none", "unknown"}:
            continue
        return normalized
    return None


def _first_int_field(envelope: OutputEnvelope, keys: Sequence[str]) -> int | None:
    for key in keys:
        value = envelope.field(key)
        if value is None:
            continue
        normalized = value.strip().lower()
        if not normalized or normalized in {"none", "unknown"}:
            continue
        try:
            return int(normalized)
        except ValueError:
            continue
    return None


def _any_true_field(envelope: OutputEnvelope, keys: Sequence[str]) -> bool:
    for key in keys:
        value = envelope.field(key)
        if value is not None and value.strip().lower() == "true":
            return True
    return False


def _validate_positive_row_count(name: str, value: object) -> None:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an integer")
    if value <= 0:
        raise ValueError(f"{name} must be positive")


def _read_source(
    source_format: str,
    uri: str | os.PathLike[str],
    *,
    schema: Mapping[str, object] | None = None,
    client: ShardLoomClient | None = None,
    engine_mode: str = "auto",
    table_snapshot: tuple[tuple[str, object], ...] = (),
    **client_config: object,
) -> LazyFrame:
    resolved_client, resources, resource_limits = _source_configuration(client, client_config, required=False)
    normalized = source_format.strip().lower().replace("_", "-")
    if normalized == "ndjson":
        normalized = "jsonl"
    if normalized not in SUPPORTED_SOURCE_FORMATS:
        raise ValueError(
            f"source_format must be one of {SUPPORTED_SOURCE_FORMATS}; got {source_format!r}"
        )
    return LazyFrame(
        source=WorkflowSource(
            source_format=normalized,
            uri=str(uri),
            schema=_normalize_schema(schema),
            table_snapshot=table_snapshot,
        ),
        client=resolved_client,
        engine_mode=_normalize_engine_mode(engine_mode),
        resources=resources,
        resource_limits=resource_limits,
    )


def _materialized_boundary_workflow(
    source_format: str,
    uri: str,
    *,
    client: ShardLoomClient | None,
    engine_mode: str,
    **client_config: object,
) -> LazyFrame:
    resolved_client, resources, resource_limits = _source_configuration(client, client_config, required=False)
    return LazyFrame(
        source=WorkflowSource(
            source_format=source_format,
            uri=uri,
        ),
        client=resolved_client,
        engine_mode=_normalize_engine_mode(engine_mode),
        resources=resources,
        resource_limits=resource_limits,
    )


def _python_object_boundary_ref(kind: str, value: object) -> str:
    value_type = type(value)
    return f"{kind}:{value_type.__module__}.{value_type.__qualname__}"


def _source_configuration(
    client: ShardLoomClient | None,
    client_config: Mapping[str, object],
    *, required: bool,
) -> tuple[ShardLoomClient, ExecutionResources | None, ExecutionResourceLimits | None]:
    """Resolve plan-bound configuration without modifying a shared transport."""

    config = dict(client_config)
    allocation = {name: config.pop(name, None) for name in (
        "resources", "memory_gb", "memory_bytes", "max_parallelism",
    )}
    limits = config.pop("resource_limits", None)
    resolved_client = _client_from_config(client, config)
    limits = merge_resource_limits(limits, getattr(resolved_client, "resource_limits", None))
    resolver = resolve_resources if required else optional_resources
    resources = resolver(
        **allocation, limits=limits, inherited=getattr(resolved_client, "resources", None),
    )
    limits = merge_resource_limits(limits, resources.limits if resources is not None else None)
    return resolved_client, resources, limits


def _client_from_config(
    client: ShardLoomClient | None,
    client_config: Mapping[str, object],
) -> ShardLoomClient:
    if client is not None:
        if client_config:
            raise ValueError("client cannot be combined with client configuration arguments")
        if isinstance(client, ShardLoomClient):
            client._ensure_open()
        return client
    config = dict(client_config)
    binary = config.pop("binary", None)
    env = config.pop("env", None)
    cwd = config.pop("cwd", None)
    repo_root = config.pop("repo_root", None)
    profile_order = config.pop("profile_order", None)
    timeout = config.pop("timeout", None)
    from ._native_backend import application_transport
    transport = application_transport(config.pop("transport", None), binary=binary, repo_root=repo_root, env=env)
    if config:
        unknown = ", ".join(sorted(str(key) for key in config))
        raise TypeError(f"unknown client configuration argument(s): {unknown}")
    if repo_root is not None:
        return ShardLoomClient.from_repo(
            repo_root,
            binary=_optional_binary(binary),
            env=_optional_env(env),
            cwd=_optional_path(cwd),
            profile_order=_optional_profile_order(profile_order) or DEFAULT_PROFILE_ORDER,
            timeout=_optional_timeout(timeout),
            transport=transport,
        )
    return ShardLoomClient.from_env(
        env=_optional_env(env),
        binary=_optional_binary(binary),
        cwd=_optional_path(cwd),
        profile_order=_optional_profile_order(profile_order),
        timeout=_optional_timeout(timeout),
        transport=transport,
    )


def _normalize_schema(schema: Mapping[str, object] | None) -> tuple[tuple[str, str], ...]:
    if schema is None:
        return ()
    return tuple((str(key), str(value)) for key, value in schema.items())


def _prepared_vortex_target_path(
    source_uri: str,
    *,
    target_vortex_path: str | os.PathLike[str] | None,
    workspace: str | os.PathLike[str] | None,
) -> str | os.PathLike[str]:
    if target_vortex_path is not None and workspace is not None:
        raise ValueError(
            "prepare_vortex accepts either target_vortex_path or workspace, not both"
        )
    if target_vortex_path is not None:
        return target_vortex_path
    if workspace is None:
        raise ValueError(
            "prepare_vortex requires target_vortex_path or workspace=... so the "
            "caller-owned VortexPreparedState artifact location is explicit"
        )
    source_name = Path(source_uri).name or "source"
    stem = Path(source_name).stem or "source"
    return Path(workspace).expanduser() / f"{stem}.vortex"


def _generated_prepared_vortex_target_path(
    stem: str,
    *,
    target_vortex_path: str | os.PathLike[str] | None,
    workspace: str | os.PathLike[str] | None,
) -> str | os.PathLike[str]:
    if target_vortex_path is not None and workspace is not None:
        raise ValueError(
            "generated prepare_vortex accepts either target_vortex_path or workspace, not both"
        )
    if target_vortex_path is not None:
        return target_vortex_path
    if workspace is None:
        raise ValueError(
            "generated prepare_vortex requires target_vortex_path or workspace=... so the "
            "caller-owned VortexPreparedState artifact location is explicit"
        )
    return Path(workspace).expanduser() / f"{_safe_generated_vortex_stem(stem)}.vortex"


def _safe_generated_vortex_stem(stem: str) -> str:
    normalized = "".join(
        char.lower() if char.isalnum() else "-" for char in str(stem).strip()
    ).strip("-")
    while "--" in normalized:
        normalized = normalized.replace("--", "-")
    return normalized or "generated-source"


def _normalize_engine_mode(engine_mode: str) -> str:
    normalized = engine_mode.strip().lower().replace("_", "-")
    if normalized not in {"auto", "batch", "live", "hybrid"}:
        raise ValueError("engine_mode must be one of ('auto', 'batch', 'live', 'hybrid')")
    return normalized


def _plain_column_name(text: str) -> bool:
    return _is_sql_identifier(text) and text.lower() not in {"true", "false", "null"}


def _column_items(columns: Sequence[object]) -> tuple[tuple[str, object], ...]:
    if len(columns) == 1 and _is_non_string_sequence(columns[0]):
        columns = cast(Sequence[object], columns[0])
    items = tuple((text, column) for column in columns if (text := str(column).strip()))
    if not items:
        raise ValueError("select columns must not be empty")
    return items


def _normalize_columns(columns: Sequence[object]) -> tuple[str, ...]:
    return tuple(text for text, _ in _column_items(columns))


def _normalize_named_projection_items(
    context: str,
    columns: Mapping[str, object] | Sequence[tuple[object, object]] | None,
    named_expressions: Mapping[str, object],
) -> tuple[tuple[str, object], ...]:
    """Normalize ordered alias/expression pairs for multi-column projection helpers."""

    raw_items: list[tuple[object, object]] = []
    if columns is not None:
        if isinstance(columns, Mapping):
            raw_items.extend(columns.items())
        elif _is_non_string_sequence(columns):
            for item in columns:
                if not _is_non_string_sequence(item) or len(item) != 2:
                    raise ValueError(
                        f"{context} sequence entries must be (name, expression) pairs"
                    )
                name, expression = item
                raw_items.append((name, expression))
        else:
            raise TypeError(
                f"{context} columns must be a mapping or sequence of (name, expression) pairs"
            )
    raw_items.extend(named_expressions.items())
    if not raw_items:
        raise ValueError(f"{context} expressions must not be empty")

    normalized: list[tuple[str, object]] = []
    seen: set[str] = set()
    for name, expression in raw_items:
        column_name = _normalize_output_column_name(name)
        if column_name in seen:
            raise ValueError(f"{context} output column names must be unique")
        seen.add(column_name)
        normalized.append((column_name, expression))
    return tuple(normalized)


def _normalize_query_target(expr: object, kwargs: Mapping[str, object]) -> str:
    parts = [f"expr={_require_non_empty('query expression', expr)}"]
    parts.extend(_normalize_extra_kwargs("query", kwargs))
    return ";".join(parts)


def _normalize_callable_transform_target(
    context: str,
    function: object,
    args: Sequence[object],
    kwargs: Mapping[str, object],
) -> str:
    parts = [f"callable={_stable_callable_name(function)}"]
    if args:
        parts.append(f"arg_count={len(args)}")
    parts.extend(_normalize_extra_kwargs(context, kwargs))
    return ";".join(parts)


def _normalize_plan_transform_name(value: object) -> str:
    text = _require_non_empty("plan transform name", value)
    if any(char in text for char in (";", "\n", "\r", "\t")):
        raise ValueError("plan transform name must be a compact label")
    return text


def _stable_callable_name(function: object) -> str:
    if isinstance(function, str):
        return _require_non_empty("callable expression", function)
    name = getattr(function, "__name__", None)
    if isinstance(name, str) and name.strip():
        return name.strip()
    type_name = type(function).__name__
    if type_name:
        return type_name
    return _require_non_empty("callable", function)


def _stable_target_value(value: object | None) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, (int, float, str)):
        return str(value)
    if isinstance(value, Mapping):
        items = [
            f"{_require_non_empty('fillna key', key)}={_stable_target_value(item_value)}"
            for key, item_value in sorted(value.items(), key=lambda item: str(item[0]))
        ]
        return "{" + ",".join(items) + "}"
    if _is_non_string_sequence(value):
        return "[" + ",".join(_stable_target_value(item) for item in value) + "]"
    return type(value).__name__


def _join_columns_for_target(name: str, value: object) -> str:
    return ",".join(_normalize_columns((value,))) or _require_non_empty(name, value)


def _optional_columns_for_target(value: object | None) -> str:
    columns = _normalize_optional_columns(value)
    return ",".join(columns) if columns else "none"


def _workflow_target_summary(value: "LazyFrame | str | os.PathLike[str]") -> str:
    if isinstance(value, LazyFrame):
        return value.operation_summary
    return _require_non_empty("workflow target", value)


def _normalize_extra_kwargs(context: str, kwargs: Mapping[str, object]) -> tuple[str, ...]:
    normalized: list[str] = []
    for key in sorted(kwargs):
        name = _normalize_output_column_name(key)
        normalized.append(f"{name}={_require_non_empty(f'{context} {name}', kwargs[key])}")
    return tuple(normalized)


def _normalize_optional_columns(columns: object | None) -> tuple[str, ...]:
    if columns is None:
        return ()
    return _normalize_columns((columns,))


def _normalize_window_expressions(expressions: Sequence[object]) -> tuple[str, ...]:
    if len(expressions) == 1 and _is_non_string_sequence(expressions[0]):
        values = [str(expression).strip() for expression in expressions[0]]
    else:
        values = [str(expression).strip() for expression in expressions]
    values = [value for value in values if value]
    if not values:
        raise ValueError("window expressions must not be empty")
    return tuple(values)


def _join_key_names(value: object) -> str:
    return ",".join(_normalize_output_column_name(name) for name in _normalize_columns((value,)))


def _normalize_join_how(value: object) -> str:
    normalized = _require_non_empty("join how", value).lower().replace("-", "_")
    aliases = {
        "inner": "inner",
        "inner_equi": "inner",
        "left": "left",
        "left_outer": "left",
        "right": "right",
        "right_outer": "right",
        "full": "full",
        "full_outer": "full",
        "outer": "full",
        "semi": "semi",
        "left_semi": "semi",
        "anti": "anti",
        "left_anti": "anti",
        "cross": "cross",
    }
    try:
        return aliases[normalized]
    except KeyError as exc:
        raise ValueError(
            "join how must be one of inner, left, right, full, semi, anti, or cross"
        ) from exc


def _require_non_empty(name: str, value: object) -> str:
    text = str(value).strip()
    if not text:
        raise ValueError(f"{name} must not be empty")
    return text


def _normalize_expression_column(value: object) -> str:
    column = _require_non_empty("column expression", value)
    parts = column.split(".")
    if len(parts) > 2 or not all(_is_sql_identifier(part) for part in parts):
        raise ValueError(
            "column expressions admit only bare column names or alias.column references"
        )
    return column


def _normalize_output_column_name(value: object) -> str:
    column = _require_non_empty("output column name", value)
    if not _is_sql_identifier(column):
        raise ValueError("output column names admit only bare SQL identifiers")
    return column


def _normalize_temporal_grid_keys(by: object, time_column: str) -> tuple[str, ...]:
    if isinstance(by, str):
        raw_keys: tuple[object, ...] = (by,)
    elif by is None:
        raise TypeError("temporal grid partition keys must be a string or iterable of strings")
    else:
        try:
            raw_keys = tuple(cast(Iterable[object], by))
        except TypeError as exc:
            raise TypeError(
                "temporal grid partition keys must be a string or iterable of strings"
            ) from exc
    keys = tuple(_normalize_temporal_grid_column(key, "partition key") for key in raw_keys)
    if len(set(keys)) != len(keys):
        raise ValueError("temporal grid partition keys must be unique")
    if time_column in keys:
        raise ValueError("temporal grid partition keys must not include the time column")
    return keys


def _normalize_temporal_grid_column(value: object, name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"temporal grid {name} must be a string identifier")
    return _normalize_output_column_name(value)


def _normalize_temporal_grid_int(
    name: str, value: object | None, *, required: bool = False,
) -> int | None:
    if value is None and not required:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"temporal grid {name} requires signed 64-bit integer ticks")
    if not -(1 << 63) <= value <= (1 << 63) - 1:
        raise ValueError(f"temporal grid {name} must fit signed 64-bit ticks")
    return value


def _normalize_temporal_grid_unit(unit: object) -> str:
    if not isinstance(unit, str):
        raise TypeError("temporal grid unit must be a string literal")
    if unit not in {"s", "ms", "us", "ns", "calendar_days", "calendar_months"}:
        raise ValueError("temporal grid unit is not supported")
    return unit


def _normalize_temporal_grid_policies(
    month_end: object, ambiguity: object,
) -> tuple[str, str]:
    if not isinstance(month_end, str):
        raise TypeError("temporal month_end must be a string literal")
    if month_end not in {"reject", "clamp"}:
        raise ValueError("temporal month_end must be 'reject' or 'clamp'")
    if not isinstance(ambiguity, str):
        raise TypeError("temporal ambiguity must be a string literal")
    if ambiguity not in {"reject", "earlier", "later"}:
        raise ValueError("temporal ambiguity must be 'reject', 'earlier', or 'later'")
    return month_end, ambiguity


def _format_named_aggregate(name: object, expression: object) -> str:
    alias = _normalize_output_column_name(name)
    aggregate_expression = _require_non_empty("aggregate expression", expression)
    return f"{aggregate_expression} AS {alias}"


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


def _interval_literal(value: object, unit: str) -> IntervalLiteral:
    return IntervalLiteral(_normalize_interval_integer(value), unit)


def _normalize_interval_integer(value: object) -> int:
    if isinstance(value, bool):
        raise ValueError("interval literal value must be a signed integer literal")
    if isinstance(value, int):
        return value
    text = _require_non_empty("interval literal value", value)
    if text in {"+", "-"} or not all(
        ch.isdigit() or (index == 0 and ch in {"+", "-"})
        for index, ch in enumerate(text)
    ):
        raise ValueError("interval literal value must be a signed integer literal")
    return int(text)


def _normalize_date_arithmetic_days(value: object) -> str:
    if isinstance(value, ColumnExpression):
        return _sql_computed_projection_expression(value)
    interval = _coerce_interval_literal(value)
    if interval is not None:
        if interval.unit != "DAY":
            raise ValueError("date arithmetic interval literals admit DAY units only")
        if builtins.abs(interval.value) > MAX_DATE_ARITHMETIC_DAYS:
            raise ValueError("date arithmetic days admits absolute values <= 366000")
        return interval.sql
    if isinstance(value, bool):
        raise ValueError("date arithmetic days must be a signed integer literal")
    if isinstance(value, int):
        days = value
    else:
        text = _require_non_empty("date arithmetic days", value)
        if text in {"+", "-"} or not all(
            ch.isdigit() or (index == 0 and ch in {"+", "-"})
            for index, ch in enumerate(text)
        ):
            raise ValueError("date arithmetic days must be a signed integer literal")
        days = int(text)
    if not -(1 << 63) <= days < (1 << 64):
        raise ValueError("date arithmetic days must fit int64 or uint64")
    return str(days)


def _normalize_timestamp_arithmetic_seconds(value: object) -> str:
    if isinstance(value, ColumnExpression):
        return _sql_computed_projection_expression(value)
    interval = _coerce_interval_literal(value)
    if interval is not None:
        seconds = interval.value * _INTERVAL_SECOND_MULTIPLIERS[interval.unit]
        if builtins.abs(seconds) > MAX_TIMESTAMP_ARITHMETIC_SECONDS:
            raise ValueError(
                "timestamp arithmetic seconds admits absolute values <= 31622400000"
            )
        return interval.sql
    if isinstance(value, bool):
        raise ValueError("timestamp arithmetic seconds must be a signed integer literal")
    if isinstance(value, int):
        seconds = value
    else:
        text = _require_non_empty("timestamp arithmetic seconds", value)
        if text in {"+", "-"} or not all(
            ch.isdigit() or (index == 0 and ch in {"+", "-"})
            for index, ch in enumerate(text)
        ):
            raise ValueError(
                "timestamp arithmetic seconds must be a signed integer literal"
            )
        seconds = int(text)
    if not -(1 << 63) <= seconds < (1 << 64):
        raise ValueError("timestamp arithmetic seconds must fit int64 or uint64")
    return str(seconds)


def _coerce_interval_literal(value: object) -> IntervalLiteral | None:
    if isinstance(value, IntervalLiteral):
        return value
    if isinstance(value, str):
        return _parse_interval_literal_sql(value)
    return None


def _parse_interval_literal_sql(value: str) -> IntervalLiteral | None:
    text = value.strip()
    lowered = text.lower()
    if not lowered.startswith("interval"):
        return None
    if len(text) > len("interval") and not text[len("interval")].isspace():
        return None
    parts = text.split(maxsplit=2)
    if len(parts) != 3 or parts[0].lower() != "interval":
        raise ValueError(
            "interval SQL literals must use INTERVAL '<signed integer>' DAY|HOUR|MINUTE|SECOND"
        )
    literal = parts[1]
    if len(literal) < 3 or not literal.startswith("'") or not literal.endswith("'"):
        raise ValueError("interval SQL literal value must be single quoted")
    unit = _normalize_interval_unit(parts[2])
    return _interval_literal(literal[1:-1], unit)


def _normalize_interval_unit(value: object) -> str:
    unit = _require_non_empty("interval unit", value).upper()
    aliases = {
        "DAY": "DAY",
        "DAYS": "DAY",
        "HOUR": "HOUR",
        "HOURS": "HOUR",
        "MINUTE": "MINUTE",
        "MINUTES": "MINUTE",
        "SECOND": "SECOND",
        "SECONDS": "SECOND",
    }
    try:
        return aliases[unit]
    except KeyError as exc:
        raise ValueError(
            "interval unit must be one of DAY, HOUR, MINUTE, or SECOND"
        ) from exc


def _sql_temporal_difference_arg(value: object, dtype: str) -> str:
    if isinstance(value, ColumnExpression):
        return value.sql
    if dtype == "date32":
        if isinstance(value, datetime):
            raise TypeError("date_diff_days arguments must be date values or columns")
        if isinstance(value, date):
            return f"DATE '{value.isoformat()}'"
    elif dtype == "timestamp_micros":
        if isinstance(value, datetime):
            return f"TIMESTAMP '{_normalize_timestamp_literal(value)}'"
    else:
        raise ValueError("temporal difference dtype must be date32 or timestamp_micros")
    raise TypeError("temporal difference arguments must be shardloom columns or typed literals")


def _sql_string_literal(value: object) -> str:
    return _sql_string_function_literal("string literal", value, allow_empty=False)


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


def _sql_string_function_literal(
    name: str, value: object, *, allow_empty: bool
) -> str:
    text = str(value)
    if not allow_empty and text == "":
        raise ValueError(f"{name} must not be empty")
    return "'" + text.replace("'", "''") + "'"


def _sql_literal(value: object) -> str:
    if value is None:
        raise ValueError("SQL NULL comparisons must use is_null() or is_not_null()")
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("SQL float literals must be finite")
        return str(value)
    if isinstance(value, Decimal):
        return _sql_decimal_literal(value)
    if isinstance(value, datetime):
        return f"TIMESTAMP '{_normalize_timestamp_literal(value)}'"
    if isinstance(value, date):
        return f"DATE '{value.isoformat()}'"
    if isinstance(value, (bytes, bytearray)):
        return f"X'{bytes(value).hex()}'"
    if isinstance(value, str):
        return _sql_string_function_literal("predicate string literal", value, allow_empty=True)
    raise TypeError(
        "SQL predicate literals must be bool, int, float, Decimal, str, bytes, date, datetime, or None"
    )


def _temporal_control_literal(name: str, value: object) -> str:
    if not isinstance(value, str):
        raise TypeError(f"temporal {name} must be a string literal")
    return _sql_literal(value)


def _temporal_value_sql(value: object) -> str:
    if isinstance(value, ColumnExpression):
        if not value.sql.strip():
            raise ValueError("temporal expression must not be empty")
        return value.sql
    return _sql_literal(value)


def _sql_decimal_literal(value: Decimal) -> str:
    """Carry exact declared decimal values; the native kernel owns evaluation."""
    precision, scale = _decimal_literal_metadata(value)
    return f"CAST('{format(value, 'f')}' AS decimal128({precision},{scale}))"


def _decimal_literal_metadata(value: Decimal) -> tuple[int, int]:
    if not value.is_finite():
        raise ValueError("Decimal literals must be finite")
    _, digits, exponent = value.as_tuple()
    assert isinstance(exponent, int)
    scale = max(-exponent, 0)
    precision = max(len(digits) + max(exponent, 0), scale, 1)
    if precision > 38 or scale > 38:
        raise ValueError("Decimal literals must fit decimal128 precision and scale <= 38")
    # Check metadata first: formatting a huge exponent must never allocate a
    # correspondingly huge SQL string. This formatted value is at most 41 bytes.
    return precision, scale


def _vortex_exact_scalar_payload(value: object) -> dict[str, object] | None:
    """Declare exact literal bytes or text; native binding owns all conversion."""
    if isinstance(value, Decimal):
        precision, scale = _decimal_literal_metadata(value)
        return {"type": f"decimal128({precision},{scale})", "value": format(value, "f")}
    if isinstance(value, datetime):
        return {"type": "timestamp_micros", "value": _normalize_timestamp_literal(value)}
    if isinstance(value, date):
        return {"type": "date32", "value": value.isoformat()}
    if isinstance(value, (bytes, bytearray)):
        return {"type": "binary", "value": bytes(value).hex()}
    return None


def _sql_complex_projection_literal(value: object) -> str:
    if value is None:
        return "NULL"
    return _sql_literal(value)


def _sql_numeric_literal(value: object) -> str:
    if isinstance(value, bool):
        raise ValueError("numeric arithmetic literals must be int or finite float values")
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("numeric arithmetic float literals must be finite")
        return str(value)
    if isinstance(value, Decimal):
        return _sql_decimal_literal(value)
    raise TypeError("numeric arithmetic literals must be int, finite float, or finite Decimal values")


def _parenthesize_numeric_operand(value: str) -> str:
    text = _require_non_empty("numeric expression", value)
    if _expression_has_numeric_operator(text) and not (
        text.startswith("(") and text.endswith(")")
    ):
        return f"({text})"
    return text


def _expression_has_numeric_operator(value: str) -> bool:
    in_quote = False
    depth = 0
    for index, char in enumerate(value):
        if char == "'":
            in_quote = not in_quote
            continue
        if in_quote:
            continue
        if char == "(":
            depth += 1
            continue
        if char == ")":
            depth -= 1
            continue
        if char in {"*", "/"}:
            return True
        if char in {"+", "-"} and not _is_unary_numeric_sign(value, index, char):
            return True
    return False


def _is_unary_numeric_sign(value: str, index: int, char: str) -> bool:
    if char not in {"+", "-"}:
        return False
    before = next(
        (candidate for candidate in reversed(value[:index]) if not candidate.isspace()),
        None,
    )
    after = next(
        (
            candidate
            for candidate in value[index + len(char) :]
            if not candidate.isspace()
        ),
        None,
    )
    return (before is None or before in "(,+-*/") and (
        after is not None and (after.isdigit() or after == ".")
    )


def _validate_balanced_expression_parentheses(value: str) -> None:
    _sql_ast.validate_balanced_parentheses(value)


def _sql_computed_projection_expression(expression: object) -> str:
    from . import _projection_sql
    return _projection_sql._sql_computed_projection_expression(expression)


def _sql_case_branch(value: object) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, (ColumnExpression, PredicateExpression)):
        text = value.sql.strip()
        if not text:
            kind = "column" if isinstance(value, ColumnExpression) else "predicate"
            raise ValueError(f"CASE branch {kind} expression must not be empty")
        return text
    return _sql_literal(value)


def _sql_string_function_text_arg(value: object, name: str) -> tuple[str, bool]:
    if isinstance(value, ColumnExpression):
        return _require_non_empty(name, value.sql), True
    return _sql_string_function_literal(name, value, allow_empty=True), False


def _normalize_substring_bound(name: str, value: object, *, minimum: int) -> int:
    if isinstance(value, bool):
        raise ValueError(f"{name} must be an integer literal")
    if isinstance(value, int):
        parsed = value
    else:
        text = _require_non_empty(name, value)
        if text in {"+", "-"} or not all(
            ch.isdigit() or (index == 0 and ch in {"+", "-"})
            for index, ch in enumerate(text)
        ):
            raise ValueError(f"{name} must be an integer literal")
        parsed = int(text)
    if parsed < minimum:
        raise ValueError(f"{name} must be >= {minimum}")
    return parsed


def _sql_in_literal(value: object) -> str:
    if value is None:
        return "NULL"
    return _sql_literal(value)


def _normalize_timestamp_literal(value: datetime) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(
            "SQL predicate datetime literals must be timezone-aware; scoped timestamp_micros admits UTC ISO timestamps only"
        )
    value = value.astimezone(timezone.utc)
    if value.microsecond:
        text = value.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    else:
        text = value.strftime("%Y-%m-%dT%H:%M:%SZ")
    return text


def _predicate_sql(value: object) -> str:
    if isinstance(value, PredicateExpression):
        return value.sql
    return _normalize_raw_or_typed_predicate("predicate expression", value)


def _predicate_sources(*values: object) -> tuple[WorkflowSource, ...]:
    from ._window import WindowSpec
    sources: list[WorkflowSource] = []
    for value in values:
        if isinstance(value, (tuple, list)):
            sources.extend(_predicate_sources(*value))
        elif isinstance(value, Mapping):
            sources.extend(_predicate_sources(*value.values()))
        elif isinstance(value, (PredicateExpression, ColumnExpression, WindowExpression, WindowSpec)):
            sources.extend(value.source_bindings)
        elif isinstance(value, LazyFrame):
            if value.client.transport == "native":
                sources.append(value._bound_relation_source())
            else:
                sources.extend(value._declared_sources())
    return tuple(sources)


def _predicate_limits(*values: object) -> ExecutionResourceLimits | None:
    """Retain every participating workflow ceiling through lazy composition.

    Ceilings intersect; resource grants keep the receiving workflow's explicit
    inheritance. This also covers source-free scalar subqueries, which carry no
    source bindings but still have an execution policy.
    """

    from ._window import WindowSpec
    limits = []
    for value in values:
        if isinstance(value, (tuple, list)):
            limits.append(_predicate_limits(*value))
        elif isinstance(value, Mapping):
            limits.append(_predicate_limits(*value.values()))
        elif isinstance(value, (PredicateExpression, ColumnExpression, WindowExpression,
                                WindowSpec, WorkflowOperation, LazyFrame)):
            limits.append(value.resource_limits)
    return merge_resource_limits(*limits)


def _normalize_raw_or_typed_predicate(name: str, value: object) -> str:
    if isinstance(value, PredicateExpression):
        return value.sql
    text = str(value).strip()
    if not text:
        raise ValueError(f"{name} must not be empty")
    _validate_raw_sql_fragment(name, text)
    return text


def _validate_raw_sql_fragment(
    name: str,
    value: str,
    *,
    allowed_keywords: tuple[str, ...] = (),
    allow_nested_queries: bool = False,
) -> None:
    _validate_sql_fragment_quotes(name, value)
    if allow_nested_queries:
        _validate_balanced_expression_parentheses(value)
    for token in _RAW_SQL_FRAGMENT_BREAKOUT_TOKENS:
        if _contains_sql_token_outside_quotes(value, token):
            raise ValueError(
                f"{name} must stay inside a scoped expression; SQL statement separators "
                "and comments are not admitted"
            )
    for keyword in _RAW_SQL_FRAGMENT_BREAKOUT_KEYWORDS:
        if keyword in allowed_keywords:
            continue
        found = (
            _find_top_level_sql_keyword_outside_quotes(value, keyword) is not None
            if allow_nested_queries else _contains_sql_keyword_outside_quotes(value, keyword)
        )
        if found:
            raise ValueError(
                f"{name} must stay inside a scoped expression; SQL clause keyword "
                f"{keyword!r} is not admitted in raw fragments"
            )


def _sql_fragment_admitted_for_local_source_statement(
    name: str,
    value: str,
    *,
    allowed_keywords: tuple[str, ...] = (),
) -> bool:
    try:
        _validate_raw_sql_fragment(
            name,
            value,
            allowed_keywords=allowed_keywords,
            # Scalar SELECTs are bounded expression children. Clause breakouts,
            # separators and comments remain denied before native SQL binding.
            allow_nested_queries=True,
        )
    except ValueError:
        return False
    return True


def _validate_sql_fragment_quotes(name: str, value: str) -> None:
    in_quote = False
    index = 0
    while index < len(value):
        if value[index] == "'":
            if in_quote and index + 1 < len(value) and value[index + 1] == "'":
                index += 2
                continue
            in_quote = not in_quote
        index += 1
    if in_quote:
        raise ValueError(f"{name} SQL string literal is not closed")


def _contains_sql_token_outside_quotes(statement: str, token: str) -> bool:
    in_quote = False
    index = 0
    while index <= len(statement) - len(token):
        char = statement[index]
        if char == "'":
            if in_quote and index + 1 < len(statement) and statement[index + 1] == "'":
                index += 2
                continue
            in_quote = not in_quote
            index += 1
            continue
        if not in_quote and statement.startswith(token, index):
            return True
        index += 1
    return False


def _like_needle(name: str, value: object) -> str:
    text = str(value)
    if not text:
        raise ValueError(f"{name} must not be empty")
    if "%" in text or "_" in text:
        raise ValueError(f"{name} must not contain SQL LIKE wildcard characters")
    return text


def _like_escape_clause(escape: object | None) -> str:
    if escape is None:
        return ""
    text = str(escape)
    if len(text) != 1:
        raise ValueError("LIKE escape character must be exactly one character")
    return f" ESCAPE {_sql_string_literal(text)}"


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


def _workflow_has_limit(operations: Sequence[WorkflowOperation]) -> bool:
    """Whether a lazy workflow already carries a finite collect bound."""

    return any(operation.kind in {"limit", "tail", "sample"} for operation in operations)


def _workflow_index_columns(operations: Sequence[WorkflowOperation]) -> tuple[str, ...]:
    """Return the explicit ShardLoom index columns, if the lazy plan records them."""

    for operation in reversed(operations):
        if operation.kind == "set_index":
            return operation.values
    return ()


def _duplicate_mask_operation_parts(
    values: Sequence[str],
) -> tuple[tuple[str, ...] | None, str]:
    if not values:
        return None, "first"
    keep = "first"
    columns: list[str] = []
    for value in values:
        if value.startswith("keep="):
            keep = value.removeprefix("keep=")
        else:
            columns.append(value)
    if keep not in {"first", "last", "false"}:
        return None, "first"
    if not columns or (columns != ["*"] and any(not _is_sql_identifier(column) for column in columns)):
        return None, keep
    return tuple(columns), keep


def _workflow_has_top_n_shape(operations: Sequence[WorkflowOperation]) -> bool:
    """Whether a lazy workflow has the sort+limit shape used for global top-N."""

    has_sort = False
    for operation in operations:
        if operation.kind == "sort":
            has_sort = True
        elif operation.kind == "limit" and has_sort:
            return True
    return False


def _sql_text_looks_like_cast(value: str) -> bool:
    normalized = value.upper()
    return "CAST(" in normalized or "TRY_CAST(" in normalized


def _sql_filter_looks_like_substring_contains(predicate: str) -> bool:
    normalized = predicate.upper()
    return (
        (" LIKE " in normalized or " NOT LIKE " in normalized)
        and "'%" in predicate
        and "%'" in predicate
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


def _vortex_tiny_predicate_from_sql(predicate: str) -> str | None:
    """Lower a scoped SQL predicate into the native Vortex primitive predicate format."""

    text = predicate.strip()
    if not text:
        return None
    if _VORTEX_TINY_COMPACT_RE.fullmatch(text):
        return text
    null_match = _VORTEX_TINY_NULL_PREDICATE_RE.fullmatch(text)
    if null_match:
        column = null_match.group(1)
        return f"is_not_null:{column}" if null_match.group(2) else f"is_null:{column}"
    compare_match = _VORTEX_TINY_INT_COMPARE_RE.fullmatch(text)
    if compare_match is None:
        return None
    column, operator, value = compare_match.groups()
    op = {
        "=": "eq",
        ">": "gt",
        ">=": "gte",
        "<": "lt",
        "<=": "lte",
    }[operator]
    return f"{op}:{column}:{value}"


def _vortex_tiny_predicate_column(predicate: str | None) -> str | None:
    if predicate is None:
        return None
    text = predicate.strip()
    null_match = _VORTEX_TINY_NULL_PREDICATE_RE.fullmatch(text)
    if null_match:
        return null_match.group(1)
    compact_match = _VORTEX_TINY_COMPACT_RE.fullmatch(text)
    if compact_match:
        return compact_match.group(2) or compact_match.group(4)
    compare_match = _VORTEX_TINY_INT_COMPARE_RE.fullmatch(text)
    if compare_match:
        return compare_match.group(1)
    return None


def _terminal_resource_kwargs(
    memory_gb: int | None,
    max_parallelism: int | None,
    spill: Mapping[str, object] | str | None = None,
    *, memory_bytes: int | None = None, resources: ExecutionResources | None = None,
    inherited: ExecutionResources | None = None,
    limits: ExecutionResourceLimits | None = None, required: bool = True,
) -> dict[str, object]:
    """Validate allocation before dispatch; keep descriptions resource-free."""

    resolver = resolve_resources if required else optional_resources
    allocation = resolver(memory_gb=memory_gb, memory_bytes=memory_bytes,
                          max_parallelism=max_parallelism, resources=resources,
                          inherited=inherited, limits=limits)
    kwargs: dict[str, object] = {
        "resources": allocation,
    }
    if spill is not None:
        kwargs["spill"] = spill
    return kwargs


def _frame_action(frame, operation, execute, *, reuse=True):
    if not isinstance(reuse, bool):
        raise TypeError("reuse must be a bool")
    session = frame.source._session
    if session is not None:
        session._ensure_open()
        return session._sql_result(operation=operation, execute=execute, reuse=reuse)
    if not reuse:
        frame.client.release_prepared()
    return execute()


def _contains_sql_keyword_outside_quotes(statement: str, keyword: str) -> bool:
    return _sql_ast.contains_keyword_outside_quotes(statement, keyword)


def _find_top_level_sql_keyword_outside_quotes(statement: str, keyword: str) -> int | None:
    return _sql_ast.find_top_level_keyword(statement, keyword)


def _is_sql_identifier(value: str) -> bool:
    if not value:
        return False
    first = value[0]
    if not (first == "_" or (first.isascii() and first.isalpha())):
        return False
    return all(ch == "_" or (ch.isascii() and ch.isalnum()) for ch in value[1:])


def _quote_sql_local_source_path(value: str) -> str:
    path = _require_non_empty("SQL local-source path", value)
    return _sql_string_literal(path)


def _normalize_join_condition(value: object) -> str:
    condition = _predicate_sql(value)
    if ";" in condition:
        raise ValueError("join condition cannot contain statement separators")
    return condition


def _normalize_sort_nulls(value: object | None) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError("sort nulls must be one of 'first' or 'last'")
    normalized = value.strip().lower().replace("_", "-")
    if normalized in {"first", "nulls-first"}:
        return "first"
    if normalized in {"last", "nulls-last"}:
        return "last"
    raise ValueError("sort nulls must be one of 'first' or 'last'")


def _format_sort_operation_values(
    direction: str,
    columns: tuple[str, ...],
    null_ordering: str | None,
) -> tuple[str, ...]:
    if null_ordering is None:
        return (direction, *columns)
    return (direction, f"{_SORT_NULLS_TOKEN_PREFIX}{null_ordering}", *columns)


def _parse_sort_operation_values(
    values: tuple[str, ...],
) -> tuple[str, tuple[str, ...], str | None]:
    direction = values[0]
    index = 1
    null_ordering = None
    if len(values) > index and values[index].startswith(_SORT_NULLS_TOKEN_PREFIX):
        null_ordering = values[index][len(_SORT_NULLS_TOKEN_PREFIX) :]
        index += 1
    columns = tuple(value for value in values[index:] if not value.startswith("keep="))
    return direction, columns, null_ordering


def _format_order_by_clause(
    columns: tuple[str, ...],
    direction: str,
    null_ordering: str | None = None,
) -> str:
    if not columns:
        return ""
    direction_label = direction.upper()
    null_clause = "" if null_ordering is None else f" NULLS {null_ordering.upper()}"
    keys = ",".join(f"{column} {direction_label}{null_clause}" for column in columns)
    return f" ORDER BY {keys}"


def _sql_join_keyword(how: str) -> str:
    return {
        "inner": "INNER JOIN",
        "left": "LEFT JOIN",
        "right": "RIGHT JOIN",
        "full": "FULL JOIN",
        "semi": "LEFT SEMI JOIN",
        "anti": "LEFT ANTI JOIN",
        "cross": "CROSS JOIN",
    }[how]


def _optional_module(module_name: str) -> object | None:
    try:
        return importlib.import_module(module_name)
    except ModuleNotFoundError:
        return None


def _row_field_order(rows: Sequence[Mapping[str, Any]]) -> tuple[str, ...]:
    fields: list[str] = []
    for row in rows:
        for key in row:
            if key not in fields:
                fields.append(str(key))
    return tuple(fields)


def _result_to_pandas(report: Result, pandas: object) -> object:
    # Object columns preserve NULL and full-width integers without float coercion.
    return getattr(pandas, "DataFrame")(report.python_objects, columns=report.result_columns, dtype=object)


def _result_to_arrow_table(report: Result, pyarrow: object) -> object:
    if getattr(report, "native_result", None) is not None:
        from ._tensor import restore_arrow_schema
        table = pyarrow.RecordBatchReader.from_stream(report.native_result).read_all()
        return restore_arrow_schema(table, report.result_schema, pyarrow)
    return arrow_table(report.result_rows, report.result_schema, pyarrow)


def _result_to_arrow_ipc(report: Result, pyarrow: object) -> bytes:
    table = _result_to_arrow_table(report, pyarrow)
    sink = getattr(pyarrow, "BufferOutputStream")()
    with pyarrow.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return sink.getvalue().to_pybytes()


def _result_to_numpy(report: Result, numpy: object) -> object:
    rows, columns = report.python_objects, report.result_columns
    # Assign whole cells to keep mixed scalars and nested values in two axes.
    values = getattr(numpy, "empty")((len(rows), len(columns)), dtype=object)
    for index, row in enumerate(rows):
        for column_index, column in enumerate(columns):
            values[index, column_index] = row[column]
    return values


def _pandas_like_records(dataframe: object) -> Sequence[Mapping[str, object]] | None:
    to_dict = getattr(dataframe, "to_dict", None)
    if not callable(to_dict):
        return None
    try:
        rows = to_dict(orient="records")
    except TypeError:
        rows = to_dict("records")
    return rows if _is_mapping_sequence(rows) else None


def _is_mapping_sequence(value: object) -> bool:
    return (
        isinstance(value, Sequence)
        and not isinstance(value, (str, bytes, bytearray))
        and all(isinstance(row, Mapping) for row in value)
    )


def _display_cell(value: object) -> str:
    if value is None:
        return ""
    return str(value)


def _normalize_fanout_outputs(
    outputs: Mapping[str, CommandPart] | Sequence[tuple[str, CommandPart]],
) -> tuple[tuple[str, CommandPart], ...]:
    if isinstance(outputs, Mapping):
        items = outputs.items()
    elif _is_non_string_sequence(outputs):
        items = outputs
    else:
        raise TypeError("fanout outputs must be a mapping or sequence of (format, path) pairs")

    normalized: list[tuple[str, CommandPart]] = []
    for item in items:
        if not _is_non_string_sequence(item) or len(item) != 2:
            raise ValueError("fanout outputs must contain (format, path) pairs")
        output_format, output_path = item
        if not isinstance(output_format, str):
            raise TypeError("fanout output format names must be strings")
        if not isinstance(output_path, (str, os.PathLike)):
            raise TypeError("fanout output paths must be strings or path-like objects")
        normalized.append(
            (
                _normalize_local_output_format(output_format),
                _require_non_empty("fanout output path", output_path),
            )
        )
    if not normalized:
        raise ValueError("fanout outputs must not be empty")
    return tuple(normalized)


def _is_non_string_sequence(value: object) -> bool:
    return isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray))


def _optional_binary(value: object) -> Binary | None:
    if value is None:
        return None
    return cast(Binary, value)


def _optional_env(value: object) -> Mapping[str, str] | None:
    if value is None:
        return None
    return cast(Mapping[str, str], value)


def _optional_path(value: object) -> str | os.PathLike[str] | None:
    if value is None:
        return None
    return cast(Union[str, os.PathLike[str]], value)


def _optional_profile_order(value: object) -> Sequence[str] | None:
    if value is None:
        return None
    return cast(Sequence[str], value)


def _optional_timeout(value: object) -> float | None:
    if value is None:
        return None
    return cast(float, value)


# Keep existing module imports available without loading reports on every request.
if _TYPE_CHECKING:
    from ._query_reports import (
        WorkflowDataQualityCheckResult as WorkflowDataQualityCheckResult,
        WorkflowDataQualityReport as WorkflowDataQualityReport,
        WorkflowNotebookPreview as WorkflowNotebookPreview,
        WorkflowProfileReport as WorkflowProfileReport,
        WorkflowQuarantineReport as WorkflowQuarantineReport,
        WorkflowSchemaField as WorkflowSchemaField,
        WorkflowSchemaMismatch as WorkflowSchemaMismatch,
        WorkflowSchemaReport as WorkflowSchemaReport,
        WorkflowSchemaValidationReport as WorkflowSchemaValidationReport,
        _WorkflowDataQualityCheckSpec as _WorkflowDataQualityCheckSpec,
    )
    from . import _reductions
    from .client import (
        EngineSelectionPlan as EngineSelectionPlan,
        VortexIngestSmokeReport as VortexIngestSmokeReport,
    )

__getattr__, __dir__, __all__ = _deferred_exports(
    globals(),
    {
        **_reports._REPORTS,
        "EngineSelectionPlan": "client",
        "VortexIngestSmokeReport": "client",
    },
)
