# SPDX-License-Identifier: Apache-2.0
"""Native expression declarations; Python never evaluates data operations.

Names, type/null rules and execution are admitted by the same SQL/expression
binder as context.sql(). Strings in column positions name columns; use lit()
for scalar values. Existing constructors are shared with the top-level API.
"""

from __future__ import annotations

from typing import TYPE_CHECKING as _TYPE_CHECKING

from ._exports import deferred_exports as _deferred_exports

from .query import ColumnExpression, PredicateExpression, col, column

__all__ = (
    "grouping", "grouping_id",
    "decimal_rescale", "decimal_add", "decimal_subtract", "decimal_multiply", "decimal_divide",
    "abs", "alnum_tokens", "all_source", "any_source", "array", "array_agg", "avg", "avg_exact", "byte_length", "case_when",
    "cast", "catalog", "ceil", "coalesce", "col", "column", "concat", "contains", "count",
    "collect_set", "count_distinct", "date_add_days", "date_day", "date_diff_days", "date_month",
    "date_sub_days", "date_trunc_minute", "date_year", "dense_rank", "ends_with",
    "arg_max", "arg_min", "corr", "covar_pop", "covar_samp", "exists_source", "extract_minute", "first", "first_value", "floor", "from_base64", "interval_days",
    "interval_hours", "interval_minutes", "interval_seconds", "is_null", "is_not_null", "is_nan", "is_infinite", "is_finite", "signbit",
    "json_extract", "lag", "last_value", "lead", "left", "length", "list", "list_length", "lit", "log1p", "lower",
    "last", "max", "mean", "mean_distinct", "median", "min", "not_exists_source", "not_regex_match", "nth_value", "null_if",
    "outer", "rank", "regex_domain", "regex_match", "regexp_replace", "replace", "right", "round", "row_in",
    "row_in_source", "row_not_in", "row_not_in_source", "row_number", "scalar_subquery",
    "stable_bucket", "starts_with", "std", "stddev", "stddev_pop", "stddev_samp", "string_agg", "strptime", "struct", "substr", "substring", "sum", "sum_exact", "timestamp_add_seconds",
    "timestamp_day", "timestamp_diff_seconds", "timestamp_hour", "timestamp_minute", "timestamp_month",
    "quantile_cont", "quantile_disc", "timestamp_second", "timestamp_sub_seconds", "timestamp_year", "try_cast", "try_strptime",
    "vector_dimension", "tensor_shape", "vector_values", "vector_element", "vector_slice",
    "vector_dot", "vector_l2_distance", "vector_cosine_similarity", "vector_norm", "vector_normalize",
    "vector_quantize_int8", "vector_dequantize_int8",
    "variant_get", "try_variant_get", "is_variant_null",
    "st_point", "st_emptypoint", "st_x", "st_y", "st_isempty", "st_npoints",
    "st_xmin", "st_ymin", "st_xmax", "st_ymax", "st_distance", "st_dwithin",
    "st_length", "st_contains", "st_covers",
    "sum_distinct", "avg_distinct", "trim", "typed_scalar_udf", "unhex", "upper", "url_domain", "var", "var_pop", "var_samp", "variance",
)


def _column(value):
    return value if isinstance(value, ColumnExpression) else col(value)


def catalog() -> tuple[dict, ...]:
    """Inspect native scalar names, aliases, argument counts and type/null rules.

    This reads inert definitions without creating a context or opening inputs.
    Aggregates, window functions and nested constructors have separate contracts.
    """
    from ._native_backend import load_native
    return tuple(load_native().scalar_function_catalog())


def _call(name, *expressions, predicate=False):
    from .query import _expression_inputs
    kind = PredicateExpression if predicate else ColumnExpression
    return kind(f"{name}({','.join(str(value) for value in expressions)})", *_expression_inputs(expressions))


def _scalar_call(name, *expressions, predicate=False):
    """Carry scalar calls to the shared typed binder when every operand can bind."""
    from . import _deferred_expression as deferred
    result = _call(name, *expressions, predicate=predicate)
    operands = (value._declaration for value in expressions)
    return deferred.attach(result, deferred.call(name.lower(), *operands))


def grouping(*columns) -> ColumnExpression:
    """Declare the UInt64 grouping omission mask, with the last key in the low bit."""
    if not 1 <= len(columns) <= 64:
        raise ValueError("grouping requires between one and 64 grouping keys")
    return _call("GROUPING", *(_column(value) for value in columns))


def grouping_id(*columns) -> ColumnExpression:
    """Alias for the same grouping omission mask."""
    if not 1 <= len(columns) <= 64:
        raise ValueError("grouping_id requires between one and 64 grouping keys")
    return _call("GROUPING_ID", *(_column(value) for value in columns))


def lit(value) -> ColumnExpression:
    """Declare a scalar literal, including null, decimal and naive microsecond datetime values."""
    from datetime import datetime, timezone
    from .query import _sql_literal
    if isinstance(value, datetime) and value.tzinfo is None:
        # Naive TimestampMicros fields use the native UTC epoch representation.
        # Reuse the SQL literal formatter while preserving every supplied field.
        value = value.replace(tzinfo=timezone.utc)
    from . import _deferred_expression as deferred
    result = ColumnExpression("NULL" if value is None else _sql_literal(value))
    return deferred.attach(result, deferred.literal(value))


if _TYPE_CHECKING:
    from ._scalar_functions import (
        decimal_rescale as decimal_rescale, decimal_add as decimal_add,
        decimal_subtract as decimal_subtract, decimal_multiply as decimal_multiply,
        decimal_divide as decimal_divide, abs as abs, floor as floor, ceil as ceil, round as round,
        length as length, byte_length as byte_length, unhex as unhex, from_base64 as from_base64,
        concat as concat, substr as substr, substring as substring, left as left, right as right,
        stable_bucket as stable_bucket,
        replace as replace, null_if as null_if, try_cast as try_cast, coalesce as coalesce,
        cast as cast, lower as lower, upper as upper, trim as trim, is_null as is_null,
        alnum_tokens as alnum_tokens, log1p as log1p,
        is_nan as is_nan, is_infinite as is_infinite, is_finite as is_finite, signbit as signbit,
        is_not_null as is_not_null, regex_match as regex_match, not_regex_match as not_regex_match,
        contains as contains, starts_with as starts_with, ends_with as ends_with,
        _predicate as _predicate, regexp_replace as regexp_replace, url_domain as url_domain,
        regex_domain as regex_domain, json_extract as json_extract,
    )
    from ._temporal_functions import (
        date_add_days as date_add_days, date_sub_days as date_sub_days,
        timestamp_add_seconds as timestamp_add_seconds,
        timestamp_sub_seconds as timestamp_sub_seconds, date_diff_days as date_diff_days,
        timestamp_diff_seconds as timestamp_diff_seconds, date_year as date_year,
        date_month as date_month, date_day as date_day, timestamp_year as timestamp_year,
        timestamp_month as timestamp_month, timestamp_day as timestamp_day,
        timestamp_hour as timestamp_hour, timestamp_minute as timestamp_minute,
        timestamp_second as timestamp_second, extract_minute as extract_minute,
        date_trunc_minute as date_trunc_minute, strptime as strptime, try_strptime as try_strptime,
    )
    from ._window_functions import (
        first_value as first_value, last_value as last_value, nth_value as nth_value, lag as lag,
        lead as lead, _offset_value as _offset_value,
    )
    import math as math
    from collections.abc import Iterable as Iterable
    from ._aggregate_functions import (
        list as list, mean as mean, mean_distinct as mean_distinct, variance as variance,
        var as var, stddev as stddev, std as std,
        sum as sum, sum_exact as sum_exact, sum_distinct as sum_distinct, min as min,
        max as max, first as first, last as last,
        arg_min as arg_min, arg_max as arg_max, array_agg as array_agg,
        collect_set as collect_set, string_agg as string_agg, median as median, quantile_cont as quantile_cont,
        quantile_disc as quantile_disc, avg as avg, avg_exact as avg_exact, avg_distinct as avg_distinct,
        var_pop as var_pop, var_samp as var_samp, stddev_pop as stddev_pop,
        stddev_samp as stddev_samp, covar_pop as covar_pop, covar_samp as covar_samp,
        corr as corr, count as count,
    )
    from ._specialized_functions import (
        st_point as st_point, st_emptypoint as st_emptypoint, st_x as st_x, st_y as st_y,
        st_isempty as st_isempty, st_npoints as st_npoints, st_xmin as st_xmin, st_ymin as st_ymin,
        st_xmax as st_xmax, st_ymax as st_ymax, st_distance as st_distance,
        st_dwithin as st_dwithin, st_length as st_length, st_contains as st_contains,
        st_covers as st_covers, list_length as list_length, vector_dimension as vector_dimension, variant_get as variant_get,
        try_variant_get as try_variant_get, is_variant_null as is_variant_null,
        tensor_shape as tensor_shape, vector_values as vector_values,
        vector_element as vector_element, vector_slice as vector_slice, vector_dot as vector_dot,
        vector_l2_distance as vector_l2_distance,
        vector_cosine_similarity as vector_cosine_similarity, vector_norm as vector_norm,
        vector_normalize as vector_normalize,
        vector_quantize_int8 as vector_quantize_int8, vector_dequantize_int8 as vector_dequantize_int8,
    )
    from .query import (
        outer as outer, scalar_subquery as scalar_subquery, row_in as row_in,
        ComplexProjectionExpression as ComplexProjectionExpression,
        interval_days as interval_days, interval_hours as interval_hours,
        interval_minutes as interval_minutes, interval_seconds as interval_seconds,
        array as array, struct as struct, typed_scalar_udf as typed_scalar_udf,
        case_when as case_when, count_distinct as count_distinct,
        rank as rank, dense_rank as dense_rank, row_number as row_number,
        row_not_in as row_not_in, row_in_source as row_in_source,
        row_not_in_source as row_not_in_source, any_source as any_source, all_source as all_source,
        exists_source as exists_source, not_exists_source as not_exists_source,
    )

__getattr__, __dir__, _ = _deferred_exports(
    globals(),
    {
        "_decimal_controls": "_scalar_expressions",
        **dict.fromkeys((
            "stable_bucket", "decimal_rescale", "decimal_add", "decimal_subtract", "decimal_multiply",
            "decimal_divide", "abs", "floor", "ceil", "round", "length", "byte_length", "unhex",
            "from_base64", "concat", "substr", "substring", "left", "right", "replace", "null_if",
            "try_cast", "coalesce", "cast", "alnum_tokens", "log1p", "lower", "upper", "trim", "is_null", "is_nan",
            "is_infinite", "is_finite", "signbit", "is_not_null", "regex_match", "not_regex_match",
            "contains", "starts_with", "ends_with", "_predicate", "regexp_replace", "url_domain",
            "regex_domain", "json_extract",
        ), "_scalar_functions"),
        **dict.fromkeys((
            "date_add_days", "date_sub_days", "timestamp_add_seconds", "timestamp_sub_seconds",
            "date_diff_days", "timestamp_diff_seconds", "date_year", "date_month", "date_day",
            "timestamp_year", "timestamp_month", "timestamp_day", "timestamp_hour",
            "timestamp_minute", "timestamp_second", "extract_minute", "date_trunc_minute",
            "strptime", "try_strptime",
        ), "_temporal_functions"),
        **dict.fromkeys((
            "first_value", "last_value", "nth_value", "lag", "lead", "_offset_value",
        ), "_window_functions"),
        **dict.fromkeys((
            "_aggregate", "sum", "sum_exact", "sum_distinct", "min", "max",
            "_normalize_aggregate_order_by", "_ordered_aggregate", "first", "last", "arg_min",
            "arg_max", "array_agg", "collect_set", "string_agg", "median", "_quantile",
            "quantile_cont", "quantile_disc", "avg", "avg_exact", "avg_distinct", "var_pop",
            "var_samp", "stddev_pop", "stddev_samp", "covar_pop", "covar_samp",
            "corr", "count",
            "list", "mean", "mean_distinct", "variance", "var", "stddev", "std",
        ), "_aggregate_functions"),
        **dict.fromkeys((
            "ComplexProjectionExpression", "interval_days", "interval_hours",
            "interval_minutes", "interval_seconds", "array", "struct", "typed_scalar_udf",
            "case_when", "count_distinct", "rank", "dense_rank", "row_number",
            "outer", "scalar_subquery", "row_in", "row_not_in", "row_in_source", "row_not_in_source",
            "any_source", "all_source", "exists_source", "not_exists_source",
        ), "query"),
        **dict.fromkeys((
            "_spatial_number", "_spatial_predicate", "st_point", "st_emptypoint", "st_x", "st_y",
            "st_isempty", "st_npoints", "st_xmin", "st_ymin", "st_xmax", "st_ymax", "st_distance",
            "st_dwithin", "st_length", "st_contains", "st_covers", "_list_operand", "list_length",
            "_vector_index", "vector_dimension", "variant_get", "try_variant_get",
            "is_variant_null", "tensor_shape", "vector_values", "vector_element", "vector_slice",
            "vector_dot", "vector_l2_distance", "vector_cosine_similarity", "vector_norm",
            "vector_normalize", "vector_quantize_int8", "vector_dequantize_int8",
        ), "_specialized_functions"),
    },
    modules={"math": "math", "Iterable": ("collections.abc", "Iterable")},
)
