# SPDX-License-Identifier: Apache-2.0
"""Declare window expressions for the shared native binder."""

from __future__ import annotations

from dataclasses import field, replace

from . import _deferred_expression as _deferred
from ._compat import dataclass
from .execution_resources import ExecutionResourceLimits
from .query import (
    ColumnExpression, WorkflowSource, _expression_inputs, _normalize_columns,
    _normalize_optional_columns, _normalize_output_column_name, _plain_column_name,
    _RAW_SQL_FRAGMENT_BREAKOUT_KEYWORDS,
)


# The SQL binder owns raw text and scoped names. A proof is valid only for
# direct references and factory-built calls with no implicit naming.
def _simple_name(name):
    return (_plain_column_name(name) and name.lower() not in _RAW_SQL_FRAGMENT_BREAKOUT_KEYWORDS
            and name.lower() not in {"as", "in", "over", "distinct", "exists", "case", "end", "not"})


def _key_name(text, item):
    if type(item) is str:
        return text if _simple_name(text) else None
    if type(item) is ColumnExpression and not item.source_bindings:
        node = item._declaration
        if node and not node.aliased and node.name == text and _simple_name(text):
            return text
    return None


def _key_names(items):
    names = tuple(_key_name(text, item) for text, item in items)
    return None if None in names else names


def _function(expression, function, source=None, argument=None):
    column = None
    if source is not None:
        column = _key_name(source.sql, source)
        if column is None:
            return expression
    object.__setattr__(expression, "_window_function", (function.lower(), column, argument))
    return expression


def _endpoint(module, value, *, start):
    if value is None:
        return ("unbounded_preceding" if start else "unbounded_following", None)
    if value == 0:
        return ("current_row", None)
    offset = module.FrameOffset.number(module.Expression.literal(abs(value)))
    return ("preceding" if value < 0 else "following", offset)


@dataclass(frozen=True, slots=True)
class _Window:
    function: str
    column: str | None
    argument: int | None
    partition: tuple[str, ...]
    order: tuple[tuple[str, bool, str | None], ...]
    rows: tuple[int | None, int | None] | None
    # Several aliases of one call share the same window state, as in SQL.
    name: str | None = field(default=None, compare=False)

    def bind(self, module):
        frame = None
        if self.rows is not None:
            start, end = self.rows
            frame = module.WindowFrame(
                "rows", _endpoint(module, start, start=True), _endpoint(module, end, start=False),
            )
        return module.WindowExpression(
            self.function, self.name, source_column=self.column, argument=self.argument,
            partition_by=self.partition, order_by=self.order, frame=frame,
        )


def _window(expression, spec):
    from ._window import WindowSpec

    if type(expression) is not ColumnExpression or type(spec) is not WindowSpec:
        return None
    partition, order = getattr(spec, "_keys", None) or (None, None)
    rows = getattr(spec, "_rows", None)
    if (not order or (spec._partition and not partition) or spec._exclusion is not None
            or (spec._frame is not None and rows is None)):
        return None
    call = getattr(expression, "_window_function", None)
    if call is not None:
        if rows is not None:
            return None
        return _Window(*call, partition or (), order, None)
    measure = expression._measure
    if (measure is None or measure.name is not None or measure.function not in {"sum", "min", "max", "avg", "count"}
            or measure.filter_column or measure.secondary_column or measure.order_by
            or measure.decimal_output or measure.separator is not None or measure.quantile_level is not None
            or (measure.column is not None and not _simple_name(measure.column))):
        return None
    function = "count_all" if measure.function == "count" and measure.column is None else measure.function
    return _Window(function, measure.column, None, partition or (), order, rows)


@dataclass(frozen=True, slots=True)
class WindowProjection:
    columns: tuple[str, ...]
    windows: tuple[_Window, ...]
    names: tuple[str, ...]
    project: tuple[tuple[str, str], ...]

    def bind(self, module, parent):
        # The native window owns its key and argument dependencies. Only
        # pass-through fields belong in its output, in declaration order.
        relation = parent.window(self.columns, [node.bind(module) for node in self.windows])
        if self.project:
            relation = relation.project([(name, module.Expression.column(source)) for name, source in self.project])
        return relation, self.names


def project_windows(operation, items):
    if operation.source_bindings:
        return
    columns, windows, outputs = [], {}, []
    for text, item in items:
        if type(item) is WindowExpression:
            window = getattr(item, "_declaration", None)
            if window is None or not window.name:
                return
            first = windows.setdefault(window, window)
            outputs.append((window.name, first.name))
        else:
            column = _key_name(text, item)
            if column is None:
                return
            columns.append(column)
            outputs.append((column, column))
    names = tuple(name for name, _ in outputs)
    if windows and len({name.lower() for name in names}) == len(names):
        direct = len(outputs) == len(columns) + len(windows) and names[:len(columns)] == tuple(columns)
        _deferred.attach(operation, WindowProjection(
            tuple(columns), tuple(windows.values()), names, () if direct else tuple(outputs),
        ))


@dataclass(frozen=True, slots=True)
class WindowExpression(_deferred.ExpressionInputs):
    """A window declaration with a portable SQL spelling."""

    sql: str
    source_bindings: tuple[WorkflowSource, ...] = ()
    resource_limits: ExecutionResourceLimits | None = None
    _declaration: _Window | None = field(default=None, init=False, repr=False, compare=False)

    def __str__(self) -> str:
        return self.sql

    def alias(self, name: str) -> "WindowExpression":
        name = _normalize_output_column_name(name)
        result = WindowExpression(f"{self.sql} AS {name}", self.source_bindings, self.resource_limits)
        window = getattr(self, "_declaration", None)
        if type(self) is WindowExpression and window and window.name is None and _simple_name(name):
            _deferred.attach(result, replace(window, name=name))
        return result


class WindowExpressions:
    """Column methods that require a window specification."""

    def over(self, specification) -> WindowExpression:
        """Apply an immutable WindowSpec through the shared native binder."""
        from ._window import WindowSpec
        if not isinstance(specification, WindowSpec):
            raise TypeError("over() requires a WindowSpec")
        result = WindowExpression(f"{self.sql} OVER ({specification.sql})",
            *_expression_inputs(self, specification))
        if not result.source_bindings:
            _deferred.attach(result, _window(self, specification))
        return result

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
        return _function(ColumnExpression(f"{function_name}()"), function_name)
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
        *_expression_inputs(order_by, partition_by),
    )
