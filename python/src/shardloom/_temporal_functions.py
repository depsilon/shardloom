# SPDX-License-Identifier: Apache-2.0
"""Temporal declarations for the functions namespace."""

from __future__ import annotations

from .functions import _column, _scalar_call, lit
from .query import ColumnExpression


def date_add_days(value, days) -> ColumnExpression:
    """Return a scoped Date32 day-add expression."""
    return _column(value).date_add_days(days)


def date_sub_days(value, days) -> ColumnExpression:
    """Return a scoped Date32 day-subtract expression."""
    return _column(value).date_sub_days(days)


def timestamp_add_seconds(value, seconds) -> ColumnExpression:
    """Return a scoped timestamp second-add expression."""
    return _column(value).timestamp_add_seconds(seconds)


def timestamp_sub_seconds(value, seconds) -> ColumnExpression:
    """Return a scoped timestamp second-subtract expression."""
    return _column(value).timestamp_sub_seconds(seconds)


def date_diff_days(value, other) -> ColumnExpression:
    """Return a scoped Date32 day-difference expression."""
    return _column(value).date_diff_days(other)


def timestamp_diff_seconds(value, other) -> ColumnExpression:
    """Return a scoped timestamp second-difference expression."""
    return _column(value).timestamp_diff_seconds(other)


def date_year(value) -> ColumnExpression:
    """Return a scoped Date32 year-extract expression."""
    return _column(value).date_year()


def date_month(value) -> ColumnExpression:
    """Return a scoped Date32 month-extract expression."""
    return _column(value).date_month()


def date_day(value) -> ColumnExpression:
    """Return a scoped Date32 day-of-month extract expression."""
    return _column(value).date_day()


def timestamp_year(value) -> ColumnExpression:
    """Return a scoped timestamp year-extract expression."""
    return _column(value).timestamp_year()


def timestamp_month(value) -> ColumnExpression:
    """Return a scoped timestamp month-extract expression."""
    return _column(value).timestamp_month()


def timestamp_day(value) -> ColumnExpression:
    """Return a scoped timestamp day-of-month extract expression."""
    return _column(value).timestamp_day()


def timestamp_hour(value) -> ColumnExpression:
    """Return a scoped timestamp hour-extract expression."""
    return _column(value).timestamp_hour()


def timestamp_minute(value) -> ColumnExpression:
    """Return a scoped timestamp minute-extract expression."""
    return _column(value).timestamp_minute()


def timestamp_second(value) -> ColumnExpression:
    """Return a scoped timestamp second-extract expression."""
    return _column(value).timestamp_second()


def extract_minute(value) -> ColumnExpression:
    """Extract a minute from integer epoch seconds or timestamp text."""
    return _column(value).extract_minute()


def date_trunc_minute(value) -> ColumnExpression:
    """Truncate integer epoch seconds or timestamp text to the minute."""
    return _column(value).date_trunc_minute()


def strptime(value, format) -> ColumnExpression:
    """Parse timestamp text using a native literal format."""
    return _scalar_call("STRPTIME", _column(value), lit(format))


def try_strptime(value, format) -> ColumnExpression:
    """Parse timestamp text with a native literal format, yielding null on parse failure."""
    return _scalar_call("TRY_STRPTIME", _column(value), lit(format))
