# SPDX-License-Identifier: Apache-2.0
"""Scalar, text and predicate declarations for the functions namespace."""

from __future__ import annotations

from .functions import _column, _scalar_call, lit
from .query import ColumnExpression, PredicateExpression


def stable_bucket(value, count: int, seed: str) -> ColumnExpression:
    """Partition a flat key into [0, count) with a reproducible, seeded hash.

    Equal keys of the same type share a bucket. Nulls form one group.
    Use this for data partitioning. It is a non-cryptographic hash.
    """
    if type(count) is not int or not 0 < count < 1 << 63:
        raise ValueError("stable_bucket count requires a positive Int64 literal")
    if not isinstance(seed, str):
        raise TypeError("stable_bucket seed requires a string")
    return _scalar_call("STABLE_BUCKET", _column(value), lit(count), lit(seed))


def decimal_rescale(value, precision, scale, rounding) -> ColumnExpression:
    """Declare native decimal rescaling with explicit precision and rounding."""
    return _column(value).decimal_rescale(precision, scale, rounding)


def decimal_add(left, right, precision, scale, rounding) -> ColumnExpression:
    """Declare native decimal addition with explicit output controls."""
    return _column(left).decimal_add(_column(right), precision, scale, rounding)


def decimal_subtract(left, right, precision, scale, rounding) -> ColumnExpression:
    """Declare native decimal subtraction with explicit output controls."""
    return _column(left).decimal_subtract(_column(right), precision, scale, rounding)


def decimal_multiply(left, right, precision, scale, rounding) -> ColumnExpression:
    """Declare native decimal multiplication with explicit output controls."""
    return _column(left).decimal_multiply(_column(right), precision, scale, rounding)


def decimal_divide(left, right, precision, scale, rounding) -> ColumnExpression:
    """Declare native decimal division with explicit output controls."""
    return _column(left).decimal_divide(_column(right), precision, scale, rounding)


def abs(value) -> ColumnExpression:
    """Declare checked absolute value over a column or expression."""
    return _column(value).abs()


def floor(value) -> ColumnExpression:
    """Declare rounding toward negative infinity."""
    return _column(value).floor()


def ceil(value) -> ColumnExpression:
    """Declare rounding toward positive infinity."""
    return _column(value).ceil()


def round(value) -> ColumnExpression:
    """Declare integer rounding with halfway values away from zero."""
    return _column(value).round()


def length(value) -> ColumnExpression:
    """Count Unicode code points in a column or expression."""
    return _column(value).length()


def byte_length(value) -> ColumnExpression:
    """Count bytes in a UTF8 or binary column or expression."""
    return _column(value).byte_length()


def unhex(value) -> ColumnExpression:
    """Declare hexadecimal text decoding to binary."""
    return _column(value).unhex()


def from_base64(value) -> ColumnExpression:
    """Declare Base64 text decoding to binary."""
    return _column(value).from_base64()


def concat(*values) -> ColumnExpression:
    """Concatenate columns or expressions; use lit() for string constants."""
    return _scalar_call("CONCAT", *(_column(value) for value in values))


def substr(value, start, length) -> ColumnExpression:
    """Take a Unicode substring with SQL start/length semantics."""
    return _column(value).substr(start, length)


substring = substr


def left(value, count) -> ColumnExpression:
    """Take a UTF8 prefix by code-point count."""
    return _column(value).left(count)


def right(value, count) -> ColumnExpression:
    """Take a UTF8 suffix by code-point count."""
    return _column(value).right(count)


def replace(value, needle, replacement) -> ColumnExpression:
    """Replace literal substrings in a column or expression."""
    return _column(value).replace(needle, replacement)


def null_if(value, other) -> ColumnExpression:
    """Return null when a column/expression equals another expression or literal."""
    return _column(value).null_if(other)


def try_cast(value, dtype) -> ColumnExpression:
    """Declare native conversion that maps malformed values to null."""
    return _column(value).try_cast(dtype)


def coalesce(*values) -> ColumnExpression:
    """Declare the first non-null expression; use lit() for scalar constants."""
    if not values:
        raise ValueError("coalesce requires at least one expression")
    return _scalar_call("COALESCE", *(_column(value) for value in values))


def cast(value, dtype) -> ColumnExpression:
    """Declare a checked native cast to a supported type."""
    return _column(value).cast(dtype)


def log1p(value) -> ColumnExpression:
    """Declare the native Float64 natural logarithm of one plus the input."""
    return _scalar_call("LOG1P", _column(value))


def alnum_tokens(value) -> ColumnExpression:
    """Split text into case-preserving ASCII alphanumeric runs in input order."""
    return _scalar_call("ALNUM_TOKENS", _column(value))


def lower(value) -> ColumnExpression:
    """Declare native lowercase conversion."""
    return _column(value).lower()


def upper(value) -> ColumnExpression:
    """Declare native uppercase conversion."""
    return _column(value).upper()


def trim(value) -> ColumnExpression:
    """Declare native whitespace trimming."""
    return _column(value).trim()


def is_null(value):
    """Declare a boolean null check."""
    return _column(value).is_null()


def is_nan(value) -> PredicateExpression:
    """Classify floating NaN values, propagating NULL validity."""
    return _column(value).is_nan()


def is_infinite(value) -> PredicateExpression:
    """Classify either floating infinity, propagating NULL validity."""
    return _column(value).is_infinite()


def is_finite(value) -> PredicateExpression:
    """Classify finite floating values, propagating NULL validity."""
    return _column(value).is_finite()


def signbit(value) -> PredicateExpression:
    """Observe a floating sign bit, including zero and NaN, with NULL propagation."""
    return _column(value).signbit()


def is_not_null(value):
    """Declare a boolean non-null check."""
    return _column(value).is_not_null()


def regex_match(value, pattern) -> PredicateExpression:
    """Match UTF8 with a literal native regular expression."""
    return _predicate("REGEX_MATCH", value, pattern)


def not_regex_match(value, pattern) -> PredicateExpression:
    """Return a scoped UTF-8 regex negation."""
    return ~regex_match(value, pattern)


def contains(value, needle) -> PredicateExpression:
    """Match a literal UTF8 substring, including percent and underscore characters."""
    return _predicate("CONTAINS", value, needle)


def starts_with(value, prefix) -> PredicateExpression:
    """Match a literal UTF8 prefix."""
    return _predicate("STARTS_WITH", value, prefix)


def ends_with(value, suffix) -> PredicateExpression:
    """Match a literal UTF8 suffix."""
    return _predicate("ENDS_WITH", value, suffix)


def _predicate(name, value, pattern):
    return _scalar_call(name, _column(value), lit(pattern), predicate=True)


def regexp_replace(value, pattern, replacement) -> ColumnExpression:
    """Apply the admitted fixed HTTP(S) domain pattern and capture replacement."""
    return _scalar_call("REGEXP_REPLACE", _column(value), lit(pattern), lit(replacement))


def url_domain(value) -> ColumnExpression:
    """Return the native URL-domain extraction expression."""
    return _column(value).url_domain()


def regex_domain(value) -> ColumnExpression:
    """Apply the fixed HTTP(S) domain-replacement expression."""
    return _column(value).regex_domain()


def json_extract(value, path) -> ColumnExpression:
    """Extract JSON using a native literal path."""
    return _scalar_call("JSON_EXTRACT", _column(value), lit(path))
