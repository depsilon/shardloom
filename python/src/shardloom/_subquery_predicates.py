# SPDX-License-Identifier: Apache-2.0
"""Build scoped predicates while retaining their source and resource owners."""

from __future__ import annotations

from . import query as q
from .query import (
    ColumnExpression, LazyFrame, PredicateExpression, _normalize_expression_column,
    _normalize_output_column_name, _predicate_limits, _predicate_sources,
)


class RelationPredicates:
    """Build scoped predicates while retaining their source and resource owners."""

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


def row_in(columns: object, rows: object) -> PredicateExpression:
    """Return a scoped bounded row-value `IN ((...),...)` predicate."""

    return _row_value_in_predicate(columns, rows, negated=False)


def row_not_in(columns: object, rows: object) -> PredicateExpression:
    """Return a scoped bounded row-value `NOT IN ((...),...)` predicate."""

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


def _row_value_in_predicate(
    columns: object, rows: object, *, negated: bool
) -> q.PredicateExpression:
    normalized_columns = _normalize_row_value_columns(columns)
    normalized_rows = _normalize_row_value_in_rows(rows, arity=len(normalized_columns))
    column_sql = ",".join(normalized_columns)
    row_sql = ",".join(
        "(" + ",".join(q._sql_in_literal(value) for value in row) + ")"
        for row in normalized_rows
    )
    operator = "NOT IN" if negated else "IN"
    return q.PredicateExpression(f"({column_sql}) {operator} ({row_sql})")


def _row_value_in_source_predicate(
    columns: object,
    source: object,
    source_columns: object,
    *,
    source_alias: object | None,
    where: object | None,
    group_by: object | None,
    having: object | None,
    order_by: object | None,
    descending: bool,
    limit: int | None,
    negated: bool,
) -> q.PredicateExpression:
    normalized_columns = _normalize_row_value_columns(columns)
    normalized_source_columns = _normalize_row_value_columns(source_columns)
    if len(normalized_source_columns) != len(normalized_columns):
        raise ValueError(
            "row-value IN subquery selected-column arity must match the source column count"
        )
    column_sql = ",".join(normalized_columns)
    source_column_sql = ",".join(normalized_source_columns)
    source_ref = _sql_in_subquery_source(source, source_alias=source_alias)
    tail = _sql_in_subquery_tail(
        where=where,
        group_by=group_by,
        having=having,
        order_by=order_by,
        descending=descending,
        limit=limit,
    )
    operator = "NOT IN" if negated else "IN"
    return q.PredicateExpression(
        f"({column_sql}) {operator} (SELECT {source_column_sql} FROM {source_ref}{tail})",
        q._predicate_sources(source, where, having),
        resource_limits=q._predicate_limits(source, where, having),
    )


def _exists_source_predicate(
    source: object,
    *,
    source_alias: object | None,
    select: object,
    where: object | None,
    group_by: object | None,
    having: object | None,
    order_by: object | None,
    descending: bool,
    limit: int | None,
    negated: bool,
) -> q.PredicateExpression:
    projection_sql = _normalize_exists_subquery_projection(select)
    source_ref = _sql_local_subquery_source(
        source, "EXISTS subquery source", source_alias=source_alias
    )
    tail = _sql_local_subquery_tail(
        where=where,
        group_by=group_by,
        having=having,
        order_by=order_by,
        descending=descending,
        limit=limit,
        limit_name="EXISTS subquery limit",
        positive_limit=False,
    )
    operator = "NOT EXISTS" if negated else "EXISTS"
    return q.PredicateExpression(
        f"{operator} (SELECT {projection_sql} FROM {source_ref}{tail})",
        q._predicate_sources(source, where, having),
        resource_limits=q._predicate_limits(source, where, having),
    )


def _quantified_source_predicate(
    column_sql: str,
    comparison: object,
    quantifier: str,
    source: object,
    source_column: object,
    *,
    source_alias: object | None,
    where: object | None,
    group_by: object | None,
    having: object | None,
    order_by: object | None,
    descending: bool,
    limit: int | None,
) -> q.PredicateExpression:
    operator = _normalize_quantified_comparison_operator(comparison)
    source_column_sql = q._normalize_expression_column(source_column)
    source_ref = _sql_local_subquery_source(
        source, "ANY/ALL subquery source", source_alias=source_alias
    )
    tail = _sql_local_subquery_tail(
        where=where,
        group_by=group_by,
        having=having,
        order_by=order_by,
        descending=descending,
        limit=limit,
        limit_name="ANY/ALL subquery limit",
        positive_limit=True,
    )
    return q.PredicateExpression(
        f"{column_sql} {operator} {quantifier} "
        f"(SELECT {source_column_sql} FROM {source_ref}{tail})",
        q._predicate_sources(source, where, having),
        resource_limits=q._predicate_limits(source, where, having),
    )


def _normalize_quantified_comparison_operator(operator: object) -> str:
    text = q._require_non_empty("ANY/ALL comparison operator", operator).lower()
    operators = {
        "=": "=",
        "==": "=",
        "eq": "=",
        "!=": "!=",
        "<>": "!=",
        "ne": "!=",
        "neq": "!=",
        "<": "<",
        "lt": "<",
        "<=": "<=",
        "le": "<=",
        "lte": "<=",
        ">": ">",
        "gt": ">",
        ">=": ">=",
        "ge": ">=",
        "gte": ">=",
    }
    try:
        return operators[text]
    except KeyError as exc:
        raise ValueError(
            "ANY/ALL comparison operator must be one of =, !=, <>, <, <=, >, >=, "
            "eq, ne, lt, le, gt, or ge"
        ) from exc


def _normalize_exists_subquery_projection(select: object) -> str:
    if isinstance(select, str) and select.strip() == "*":
        return "*"
    if isinstance(select, q.ColumnExpression):
        return q._normalize_expression_column(select.sql)
    if q._is_non_string_sequence(select):
        columns = tuple(q._normalize_expression_column(item) for item in select)
        if not columns:
            raise ValueError("EXISTS subquery projection columns must not be empty")
        if len(set(columns)) != len(columns):
            raise ValueError("EXISTS subquery projection columns must be unique")
        return ",".join(columns)
    if isinstance(select, str):
        return q._normalize_expression_column(select)
    return q._sql_literal(select)


def _normalize_row_value_columns(columns: object) -> tuple[str, ...]:
    if q._is_non_string_sequence(columns):
        raw_columns = tuple(columns)
    else:
        raw_columns = (columns,)
    normalized = tuple(q._normalize_expression_column(column) for column in raw_columns)
    if len(normalized) < 2:
        raise ValueError("row-value IN predicates require at least two columns")
    if len(set(normalized)) != len(normalized):
        raise ValueError("row-value IN predicate columns must be unique")
    return normalized


def _normalize_row_value_in_rows(
    rows: object, *, arity: int
) -> tuple[tuple[object, ...], ...]:
    if not q._is_non_string_sequence(rows):
        raise TypeError("row-value IN predicates require a sequence of literal rows")
    normalized_rows: list[tuple[object, ...]] = []
    for row in rows:
        if not q._is_non_string_sequence(row):
            raise TypeError("row-value IN literal rows must be sequences")
        normalized_row = tuple(row)
        if len(normalized_row) != arity:
            raise ValueError(
                "row-value IN literal row arity must match the source column count"
            )
        normalized_rows.append(normalized_row)
    if not normalized_rows:
        raise ValueError("row-value IN predicates require at least one literal row")
    if len(normalized_rows) > 32:
        raise ValueError("row-value IN predicates admit at most 32 literal rows")
    return tuple(normalized_rows)


def _sql_in_subquery_source(
    source: object, *, source_alias: object | None = None
) -> str:
    return _sql_local_subquery_source(
        source, "IN subquery source", source_alias=source_alias
    )


def _sql_local_subquery_source(
    source: object, name: str, *, source_alias: object | None = None
) -> str:
    if isinstance(source, q.LazyFrame):
        if source.client.transport == "native":
            source_ref = source._bound_relation_source().uri
        elif source.operations or source.source.relation is not None:
            statement = source._relation_statement()
            if statement is None:
                raise ValueError("source subquery contains an operation without native relational lowering")
            source_ref = f"({statement})"
            if source_alias is None:
                source_alias = "_sl_subquery"
        else:
            source_ref = q._quote_sql_local_source_path(source.source.uri)
    else:
        source_ref = q._quote_sql_local_source_path(q._require_non_empty(name, source))
    if source_alias is None:
        return source_ref
    alias = q._normalize_output_column_name(source_alias)
    if alias.lower() == "outer":
        raise ValueError("local subquery source alias 'outer' is reserved")
    return f"{source_ref} AS {alias}"


def _sql_in_subquery_tail(
    *,
    where: object | None,
    group_by: object | None,
    having: object | None,
    order_by: object | None,
    descending: bool,
    limit: int | None,
) -> str:
    return _sql_local_subquery_tail(
        where=where,
        group_by=group_by,
        having=having,
        order_by=order_by,
        descending=descending,
        limit=limit,
        limit_name="IN subquery limit",
        positive_limit=True,
    )


def _sql_local_subquery_tail(
    *,
    where: object | None,
    group_by: object | None,
    having: object | None,
    order_by: object | None,
    descending: bool,
    limit: int | None,
    limit_name: str,
    positive_limit: bool,
) -> str:
    tail = ""
    if where is not None:
        tail = f"{tail} WHERE {q._predicate_sql(where)}"
    group_columns = _normalize_in_subquery_order_by(group_by)
    if having is not None and not group_columns:
        raise ValueError("source subquery HAVING requires group_by in this scoped helper")
    if group_columns:
        tail = f"{tail} GROUP BY {','.join(group_columns)}"
    if having is not None:
        tail = f"{tail} HAVING {q._predicate_sql(having)}"
    order_columns = _normalize_in_subquery_order_by(order_by)
    if order_columns:
        direction = "desc" if descending else "asc"
        tail = f"{tail}{q._format_order_by_clause(order_columns, direction)}"
    if limit is not None:
        if positive_limit:
            normalized_limit = q._normalize_positive_int(limit_name, limit)
        else:
            normalized_limit = q._normalize_non_negative_int(limit_name, limit)
        tail = f"{tail} LIMIT {normalized_limit}"
    return tail


def _normalize_in_subquery_order_by(value: object | None) -> tuple[str, ...]:
    if value is None:
        return ()
    if isinstance(value, q.ColumnExpression):
        return (q._normalize_expression_column(value.sql),)
    if q._is_non_string_sequence(value):
        return tuple(q._normalize_expression_column(item) for item in value)
    return (q._normalize_expression_column(value),)
