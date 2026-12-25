# SPDX-License-Identifier: Apache-2.0
"""Specialized spatial, vector and variant declarations for the shared binder."""

from __future__ import annotations

from .functions import _call, _column, lit
from .query import ColumnExpression, ComplexProjectionExpression, PredicateExpression


def _spatial_number(value):
    if value is None or type(value) in {int, float}:
        return lit(value)
    return _column(value)


def _spatial_predicate(name, *args):
    expression = _call(name, *args)
    return PredicateExpression(expression.sql, expression.source_bindings,
        resource_limits=expression.resource_limits)


def st_point(x, y) -> ColumnExpression:
    """Declare a native 2D Point constructor; coordinate conversion is exact."""
    return _call("ST_POINT", _spatial_number(x), _spatial_number(y))


def st_emptypoint() -> ColumnExpression:
    """Declare a nonnull empty Point, distinct from SQL NULL."""
    return _call("ST_EMPTYPOINT")


def st_x(value) -> ColumnExpression:
    """Read Point x; empty or null Points produce NULL."""
    return _call("ST_X", _column(value))


def st_y(value) -> ColumnExpression:
    """Read Point y; empty or null Points produce NULL."""
    return _call("ST_Y", _column(value))


def st_isempty(value) -> PredicateExpression:
    """Test geometric emptiness while propagating SQL NULL."""
    return _spatial_predicate("ST_ISEMPTY", _column(value))


def st_npoints(value) -> ColumnExpression:
    """Count stored vertices, including polygon closing vertices."""
    return _call("ST_NPOINTS", _column(value))


def st_xmin(value) -> ColumnExpression:
    """Read the minimum planar x coordinate; empty geometries produce NULL."""
    return _call("ST_XMIN", _column(value))


def st_ymin(value) -> ColumnExpression:
    """Read the minimum planar y coordinate; empty geometries produce NULL."""
    return _call("ST_YMIN", _column(value))


def st_xmax(value) -> ColumnExpression:
    """Read the maximum planar x coordinate; empty geometries produce NULL."""
    return _call("ST_XMAX", _column(value))


def st_ymax(value) -> ColumnExpression:
    """Read the maximum planar y coordinate; empty geometries produce NULL."""
    return _call("ST_YMAX", _column(value))


def st_distance(left, right) -> ColumnExpression:
    """Declare exact-rounding planar Point distance in coordinate units."""
    return _call("ST_DISTANCE", _column(left), _column(right))


def st_dwithin(left, right, radius) -> PredicateExpression:
    """Compare exact squared Point distance to a finite nonnegative radius."""
    return _spatial_predicate("ST_DWITHIN", _column(left), _column(right), _spatial_number(radius))


def st_length(value) -> ColumnExpression:
    """Declare planar LineString length in coordinate units."""
    return _call("ST_LENGTH", _column(value))


def st_contains(polygon, point) -> PredicateExpression:
    """Test Polygon interior against a Point; boundary points are false."""
    return _spatial_predicate("ST_CONTAINS", _column(polygon), _column(point))


def st_covers(polygon, point) -> PredicateExpression:
    """Test a Polygon against a Point, including exterior and hole boundaries."""
    return _spatial_predicate("ST_COVERS", _column(polygon), _column(point))


def _vector_operand(value):
    if isinstance(value, (ColumnExpression, ComplexProjectionExpression)):
        return value
    return _column(value)


def _vector_index(value):
    if isinstance(value, ColumnExpression):
        return value
    if isinstance(value, str):
        return _column(value)
    if value is None or (isinstance(value, int) and not isinstance(value, bool)):
        return lit(value)
    raise TypeError("vector index and slice bounds must be columns, expressions, integers, or None")


def vector_dimension(value) -> ColumnExpression:
    """Declare the native dimension inspector for a vector column or expression."""
    return _call("VECTOR_DIMENSION", _vector_operand(value))


def variant_get(value, path: str) -> ColumnExpression:
    """Extract a native Variant path, preserving present Variant null values."""
    if type(path) is not str:
        raise TypeError("Variant path must be a literal string")
    return _call("VARIANT_GET", _column(value), lit(path))


def try_variant_get(value, path: str, dtype: str) -> ColumnExpression:
    """Extract an explicitly typed Variant value; absent or uncastable values are NULL."""
    if type(path) is not str or type(dtype) is not str:
        raise TypeError("Variant path and target type must be literal strings")
    return _call("TRY_VARIANT_GET", _column(value), lit(path), lit(dtype))


def is_variant_null(value) -> PredicateExpression:
    """Test for an embedded Variant null; SQL NULL produces false."""
    expression = _call("IS_VARIANT_NULL", _column(value))
    return PredicateExpression(expression.sql, expression.source_bindings,
        resource_limits=expression.resource_limits)


def tensor_shape(value, layout="logical") -> ColumnExpression:
    """Declare tensor shape inspection in logical or physical dimension order."""
    if type(layout) is not str or layout not in {"logical", "physical"}:
        raise ValueError("layout must be exactly 'logical' or 'physical'")
    return _call("TENSOR_SHAPE", _vector_operand(value), lit(layout))


def vector_values(value) -> ColumnExpression:
    """Declare extraction of dense vector values without embedding identity."""
    return _call("VECTOR_VALUES", _vector_operand(value))


def vector_element(value, index) -> ColumnExpression:
    """Declare selection of one component by a zero-based or negative index."""
    return _call("VECTOR_ELEMENT", _vector_operand(value), _vector_index(index))


def vector_slice(value, start, end=...) -> ColumnExpression:
    """Declare a start-inclusive, end-exclusive dense vector slice."""
    arguments = (_vector_operand(value), _vector_index(start))
    if end is ...:
        return _call("VECTOR_SLICE", *arguments)
    return _call("VECTOR_SLICE", *arguments, _vector_index(end))


def vector_dot(left, right) -> ColumnExpression:
    """Declare native dot product between two dense vectors."""
    return _call("VECTOR_DOT", _vector_operand(left), _vector_operand(right))


def vector_l2_distance(left, right) -> ColumnExpression:
    """Declare native Euclidean distance between two dense vectors."""
    return _call("VECTOR_L2_DISTANCE", _vector_operand(left), _vector_operand(right))


def vector_cosine_similarity(left, right) -> ColumnExpression:
    """Declare native cosine similarity between two dense vectors."""
    return _call("VECTOR_COSINE_SIMILARITY", _vector_operand(left), _vector_operand(right))


def vector_norm(value) -> ColumnExpression:
    """Declare the Euclidean norm of a dense vector."""
    return _call("VECTOR_NORM", _vector_operand(value))


def vector_normalize(value) -> ColumnExpression:
    """Declare dense vector normalization to F64 components."""
    return _call("VECTOR_NORMALIZE", _vector_operand(value))


def vector_quantize_int8(value) -> ColumnExpression:
    """Encode a selected dense list as a derived affine Int8 column."""
    return _call("VECTOR_QUANTIZE_INT8", _vector_operand(value))


def vector_dequantize_int8(value) -> ColumnExpression:
    """Reconstruct Float64 values from per-vector Int8 codes and Float32 scales."""
    return _call("VECTOR_DEQUANTIZE_INT8", _vector_operand(value))
