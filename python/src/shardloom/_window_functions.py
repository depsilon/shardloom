# SPDX-License-Identifier: Apache-2.0
"""Window value declarations for the functions namespace."""

from __future__ import annotations

from .functions import _call, _column, lit
from .query import ColumnExpression


def first_value(value) -> ColumnExpression:
    """Select the first value of the frame supplied with over()."""
    return _call("FIRST_VALUE", _column(value))


def last_value(value) -> ColumnExpression:
    """Select the last value of the frame supplied with over()."""
    return _call("LAST_VALUE", _column(value))


def nth_value(value, position: int) -> ColumnExpression:
    """Select a value by its one-based position in the frame supplied with over()."""
    if type(position) is not int or not 1 <= position <= (1 << 64) - 1:
        raise ValueError("nth_value position must be a positive UInt64")
    return _call("NTH_VALUE", _column(value), lit(position))


def lag(value, offset: int = 1) -> ColumnExpression:
    """Select an earlier ordered value; admitted offsets are 1 through 50000."""
    return _offset_value("LAG", value, offset)


def lead(value, offset: int = 1) -> ColumnExpression:
    """Select a later ordered value; admitted offsets are 1 through 50000."""
    return _offset_value("LEAD", value, offset)


def _offset_value(name, value, offset):
    if type(offset) is not int or not 1 <= offset <= 50_000:
        raise ValueError("LAG/LEAD window offset must be between 1 and 50000")
    from ._window_expressions import _function
    source = _column(value)
    return _function(_call(name, source, lit(offset)), name, source, offset)
