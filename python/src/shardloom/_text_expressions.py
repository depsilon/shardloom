# SPDX-License-Identifier: Apache-2.0
"""Text, pattern and binary expression declarations."""

from __future__ import annotations

from .query import (
    ColumnExpression, PredicateExpression, _predicate_limits, _predicate_sources,
    _require_non_empty, _sql_string_function_literal, _sql_string_function_text_arg, _sql_string_literal,
)


class TextExpressions:
    """Text, pattern and binary expression declarations."""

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
