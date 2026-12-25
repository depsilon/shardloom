# SPDX-License-Identifier: Apache-2.0
"""Optional aggregate constructors sharing the native reduction declarations."""

from __future__ import annotations

import math
from collections.abc import Iterable

from .functions import _call, _column, lit
from .query import ColumnExpression


def _aggregate(name, *values, distinct=False, level=None, precision=None, scale=None, rounding=None):
    if not isinstance(distinct, bool):
        raise TypeError("distinct must be a bool")
    inputs = tuple(_column(value) for value in values)
    arguments = inputs if level is None else (*inputs, lit(level))
    controls = (precision, scale, rounding)
    output = None
    if any(value is not None for value in controls):
        if any(value is None for value in controls):
            raise ValueError("decimal output requires precision, scale and rounding together")
        from ._scalar_expressions import _decimal_controls

        output = _decimal_controls(*controls)
        arguments = (*arguments, *(lit(value) for value in output))
    if distinct:
        from .query import _expression_inputs
        result = ColumnExpression(
            f"{name}(DISTINCT {', '.join(str(argument) for argument in arguments)})",
            *_expression_inputs(arguments),
        )
        name += "_distinct"
    else:
        result = _call(name, *arguments)
    from . import _reductions
    return _reductions.declare(result, name, *inputs, decimal_output=output, quantile_level=level)


def sum(value, *, distinct: bool = False, precision=None, scale=None, rounding=None) -> ColumnExpression:
    """Declare native SUM, ignoring nulls and optionally using exact distinct membership."""
    return _aggregate("SUM", value, distinct=distinct, precision=precision, scale=scale, rounding=rounding)


def sum_distinct(value, *, precision=None, scale=None, rounding=None) -> ColumnExpression:
    """Declare native SUM over distinct non-null values."""
    return sum(value, distinct=True, precision=precision, scale=scale, rounding=rounding)


def min(value) -> ColumnExpression:
    """Declare native MIN over non-null values."""
    return _aggregate("MIN", value)


def max(value) -> ColumnExpression:
    """Declare native MAX over non-null values."""
    return _aggregate("MAX", value)


def _normalize_aggregate_order_by(order_by) -> tuple[tuple[ColumnExpression, bool, str | None], ...]:
    if isinstance(order_by, (str, ColumnExpression)):
        entries = (order_by,)
    else:
        if not isinstance(order_by, Iterable):
            raise TypeError("order_by must be a column, expression, or iterable of order keys")
        entries = tuple(order_by)

    normalized = []
    for entry in entries:
        if isinstance(entry, (str, ColumnExpression)):
            normalized.append((_column(entry), False, None))
            continue
        if type(entry) is not tuple or len(entry) != 3:
            raise TypeError(
                "order_by entries must be columns/expressions or exact (column, descending, nulls) triples"
            )
        column, descending, nulls = entry
        if not isinstance(column, (str, ColumnExpression)):
            raise TypeError("aggregate order key column must be a string or ColumnExpression")
        if type(descending) is not bool:
            raise TypeError("aggregate order key direction must be bool")
        if nulls is not None and (type(nulls) is not str or nulls not in {"first", "last"}):
            raise ValueError("aggregate order key nulls must be None, 'first', or 'last'")
        normalized.append((_column(column), descending, nulls))
    return tuple(normalized)


def _ordered_aggregate(name, arguments, order_by, *, separator=None) -> ColumnExpression:
    expressions = tuple(_column(value) for value in arguments)
    ordering = _normalize_aggregate_order_by(order_by)
    body = ",".join(str(value) for value in expressions)
    if separator is not None:
        body += "," + str(lit(separator))
    if ordering:
        terms = []
        for column, descending, nulls in ordering:
            term = f"{column} {'DESC' if descending else 'ASC'}"
            if nulls is not None:
                term += f" NULLS {nulls.upper()}"
            terms.append(term)
        body += " ORDER BY " + ",".join(terms)
    from .query import _expression_inputs
    dependencies = (*expressions, *(column for column, _, _ in ordering))
    result = ColumnExpression(
        f"{name}({body})",
        *_expression_inputs(dependencies),
    )
    from . import _reductions
    return _reductions.declare(result, name, *expressions, order_by=ordering, separator=separator)


def first(value, *, order_by=()) -> ColumnExpression:
    """Select the first value, retaining NULL; equal order keys follow input order."""
    return _ordered_aggregate("FIRST", (value,), order_by)


def last(value, *, order_by=()) -> ColumnExpression:
    """Select the last value, retaining NULL; equal order keys follow input order."""
    return _ordered_aggregate("LAST", (value,), order_by)


def arg_min(value, key, *, order_by=()) -> ColumnExpression:
    """Select the value at the minimum key, skipping NULL pairs; ties use declared then input order."""
    return _ordered_aggregate("ARG_MIN", (value, key), order_by)


def arg_max(value, key, *, order_by=()) -> ColumnExpression:
    """Select the value at the maximum key, skipping NULL pairs; ties use declared then input order."""
    return _ordered_aggregate("ARG_MAX", (value, key), order_by)


def array_agg(value, *, order_by=()) -> ColumnExpression:
    """Collect original typed values, including NULLs and duplicates; an empty domain yields NULL."""
    return _ordered_aggregate("ARRAY_AGG", (value,), order_by)


list = array_agg


def collect_set(value) -> ColumnExpression:
    """Return distinct non-null values in ascending order, or NULL if none remain."""
    return _aggregate("COLLECT_SET", value)


def string_agg(value, separator: str, *, order_by=()) -> ColumnExpression:
    """Join non-NULL UTF-8 values with a literal separator; an empty domain yields NULL."""
    if not isinstance(separator, str):
        raise TypeError("string_agg separator must be a literal string")
    return _ordered_aggregate("STRING_AGG", (value,), order_by, separator=separator)


def median(value, *, precision=None, scale=None, rounding=None) -> ColumnExpression:
    """Declare continuous median (quantile 0.5) over non-null values."""
    return _aggregate("MEDIAN", value, precision=precision, scale=scale, rounding=rounding)


def _quantile(name, value, level, precision=None, scale=None, rounding=None) -> ColumnExpression:
    if type(level) not in (int, float):
        raise TypeError("quantile level must be an int or float")
    try:
        level = float(level)
    except OverflowError as error:
        raise ValueError("quantile level must be finite and between 0 and 1 inclusive") from error
    if not math.isfinite(level) or not 0 <= level <= 1:
        raise ValueError("quantile level must be finite and between 0 and 1 inclusive")
    if level == 0.0:
        level = 0.0
    return _aggregate(name, value, level=level, precision=precision, scale=scale, rounding=rounding)


def quantile_cont(value, level, *, precision=None, scale=None, rounding=None) -> ColumnExpression:
    """Declare continuous quantile with linear interpolation over ordered non-null values."""
    return _quantile("QUANTILE_CONT", value, level, precision, scale, rounding)


def quantile_disc(value, level) -> ColumnExpression:
    """Declare discrete quantile returning an original typed selected value."""
    return _quantile("QUANTILE_DISC", value, level)


def avg(value, *, distinct: bool = False, precision=None, scale=None, rounding=None) -> ColumnExpression:
    """Declare native AVG, ignoring nulls and optionally using exact distinct membership."""
    return _aggregate("AVG", value, distinct=distinct, precision=precision, scale=scale, rounding=rounding)


mean = avg


def sum_exact(value) -> ColumnExpression:
    """Sum primitive numbers with exact accumulation and one Float64 rounding."""
    return _aggregate("SUM_EXACT", value)


def avg_exact(value) -> ColumnExpression:
    """Average primitive numbers with exact accumulation and one Float64 rounding."""
    return _aggregate("AVG_EXACT", value)


def avg_distinct(value, *, precision=None, scale=None, rounding=None) -> ColumnExpression:
    """Declare native AVG over distinct non-null values."""
    return avg(value, distinct=True, precision=precision, scale=scale, rounding=rounding)


mean_distinct = avg_distinct


def var_pop(value) -> ColumnExpression:
    """Declare population variance over primitive numeric values, ignoring nulls; a singleton yields zero."""
    return _aggregate("VAR_POP", value)


def var_samp(value) -> ColumnExpression:
    """Declare sample variance over primitive numeric values, ignoring nulls; fewer than two yields null."""
    return _aggregate("VAR_SAMP", value)


variance = var_samp
var = var_samp


def stddev_pop(value) -> ColumnExpression:
    """Declare population standard deviation over primitive numeric values, ignoring nulls; a singleton yields zero."""
    return _aggregate("STDDEV_POP", value)


def stddev_samp(value) -> ColumnExpression:
    """Declare sample standard deviation over primitive numeric values, ignoring nulls; fewer than two yields null."""
    return _aggregate("STDDEV_SAMP", value)


stddev = stddev_samp
std = stddev_samp


def covar_pop(left, right) -> ColumnExpression:
    """Declare population covariance for primitive numeric pairs, dropping rows where either input is null; a singleton yields zero."""
    return _aggregate("COVAR_POP", left, right)


def covar_samp(left, right) -> ColumnExpression:
    """Declare sample covariance for primitive numeric pairs, dropping rows where either input is null; fewer than two yields null."""
    return _aggregate("COVAR_SAMP", left, right)


def corr(left, right) -> ColumnExpression:
    """Declare correlation for primitive numeric pairs, dropping rows where either input is null; zero variance yields null."""
    return _aggregate("CORR", left, right)


def count(value=None) -> ColumnExpression:
    """Count all rows with no argument; otherwise count non-null values."""
    if value is None or isinstance(value, str) and value == "*":
        from . import _reductions
        return _reductions.count_all()
    return _aggregate("COUNT", value)
