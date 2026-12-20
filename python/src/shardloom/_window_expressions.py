# SPDX-License-Identifier: Apache-2.0
"""Declare window expressions for the shared native binder."""

from __future__ import annotations

from . import _deferred_expression as _deferred
from ._compat import dataclass
from .execution_resources import ExecutionResourceLimits
from .query import (
    ColumnExpression, WorkflowSource, _expression_inputs, _normalize_columns,
    _normalize_optional_columns, _normalize_output_column_name,
)


@dataclass(frozen=True, slots=True)
class WindowExpression(_deferred.ExpressionInputs):
    """A SQL window declaration submitted to the shared native engine."""

    sql: str
    source_bindings: tuple[WorkflowSource, ...] = ()
    resource_limits: ExecutionResourceLimits | None = None

    def __str__(self) -> str:
        return self.sql

    def alias(self, name: str) -> "WindowExpression":
        return WindowExpression(f"{self.sql} AS {_normalize_output_column_name(name)}",
            self.source_bindings, self.resource_limits)


class WindowExpressions:
    """Column methods that require a window specification."""

    def over(self, specification) -> WindowExpression:
        """Apply an immutable WindowSpec through the shared native binder."""
        from ._window import WindowSpec
        if not isinstance(specification, WindowSpec):
            raise TypeError("over() requires a WindowSpec")
        return WindowExpression(f"{self.sql} OVER ({specification.sql})",
            *_expression_inputs(self, specification))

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
        *_expression_inputs(order_by, partition_by),
    )
