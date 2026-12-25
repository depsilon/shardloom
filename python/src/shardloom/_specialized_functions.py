# SPDX-License-Identifier: Apache-2.0
"""Specialized spatial, vector and variant declarations for the shared binder."""

from __future__ import annotations

from .functions import _column, _scalar_call, lit
from .query import ColumnExpression, ComplexProjectionExpression, PredicateExpression


def _spatial_number(value):
    if value is None or type(value) in {int, float}:
        return lit(value)
    return _column(value)


def _spatial_predicate(name, *args):
    return _scalar_call(name, *args, predicate=True)


def st_point(x, y) -> ColumnExpression:
    """Declare a native 2D Point constructor; coordinate conversion is exact."""
    return _scalar_call("ST_POINT", _spatial_number(x), _spatial_number(y))


def st_emptypoint() -> ColumnExpression:
    """Declare a nonnull empty Point, distinct from SQL NULL."""
    return _scalar_call("ST_EMPTYPOINT")


def st_x(value) -> ColumnExpression:
    """Read Point x; empty or null Points produce NULL."""
    return _scalar_call("ST_X", _column(value))


def st_y(value) -> ColumnExpression:
    """Read Point y; empty or null Points produce NULL."""
    return _scalar_call("ST_Y", _column(value))


def st_isempty(value) -> PredicateExpression:
    """Test geometric emptiness while propagating SQL NULL."""
    return _spatial_predicate("ST_ISEMPTY", _column(value))


def st_npoints(value) -> ColumnExpression:
    """Count stored vertices, including polygon closing vertices."""
    return _scalar_call("ST_NPOINTS", _column(value))


def st_xmin(value) -> ColumnExpression:
    """Read the minimum planar x coordinate; empty geometries produce NULL."""
    return _scalar_call("ST_XMIN", _column(value))


def st_ymin(value) -> ColumnExpression:
    """Read the minimum planar y coordinate; empty geometries produce NULL."""
    return _scalar_call("ST_YMIN", _column(value))


def st_xmax(value) -> ColumnExpression:
    """Read the maximum planar x coordinate; empty geometries produce NULL."""
    return _scalar_call("ST_XMAX", _column(value))


def st_ymax(value) -> ColumnExpression:
    """Read the maximum planar y coordinate; empty geometries produce NULL."""
    return _scalar_call("ST_YMAX", _column(value))


def st_distance(left, right) -> ColumnExpression:
    """Declare exact-rounding planar Point distance in coordinate units."""
    return _scalar_call("ST_DISTANCE", _column(left), _column(right))


def st_dwithin(left, right, radius) -> PredicateExpression:
    """Compare exact squared Point distance to a finite nonnegative radius."""
    return _spatial_predicate("ST_DWITHIN", _column(left), _column(right), _spatial_number(radius))


def st_length(value) -> ColumnExpression:
    """Declare planar LineString length in coordinate units."""
    return _scalar_call("ST_LENGTH", _column(value))


def st_contains(polygon, point) -> PredicateExpression:
    """Test Polygon interior against a Point; boundary points are false."""
    return _spatial_predicate("ST_CONTAINS", _column(polygon), _column(point))


def st_covers(polygon, point) -> PredicateExpression:
    """Test a Polygon against a Point, including exterior and hole boundaries."""
    return _spatial_predicate("ST_COVERS", _column(polygon), _column(point))


def _list_operand(value):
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


def list_length(value) -> ColumnExpression:
    """Count all elements of a native list, including null elements."""
    return _scalar_call("LIST_LENGTH", _list_operand(value))


def vector_dimension(value) -> ColumnExpression:
    """Declare the native dimension inspector for a vector column or expression."""
    return _scalar_call("VECTOR_DIMENSION", _list_operand(value))


def variant_get(value, path: str) -> ColumnExpression:
    """Extract a native Variant path, preserving present Variant null values."""
    if type(path) is not str:
        raise TypeError("Variant path must be a literal string")
    return _scalar_call("VARIANT_GET", _column(value), lit(path))


def try_variant_get(value, path: str, dtype: str) -> ColumnExpression:
    """Extract an explicitly typed Variant value; absent or uncastable values are NULL."""
    if type(path) is not str or type(dtype) is not str:
        raise TypeError("Variant path and target type must be literal strings")
    return _scalar_call("TRY_VARIANT_GET", _column(value), lit(path), lit(dtype))


def is_variant_null(value) -> PredicateExpression:
    """Test for an embedded Variant null; SQL NULL produces false."""
    return _scalar_call("IS_VARIANT_NULL", _column(value), predicate=True)


def tensor_shape(value, layout="logical") -> ColumnExpression:
    """Declare tensor shape inspection in logical or physical dimension order."""
    if type(layout) is not str or layout not in {"logical", "physical"}:
        raise ValueError("layout must be exactly 'logical' or 'physical'")
    return _scalar_call("TENSOR_SHAPE", _list_operand(value), lit(layout))


def vector_values(value) -> ColumnExpression:
    """Declare extraction of dense vector values without embedding identity."""
    return _scalar_call("VECTOR_VALUES", _list_operand(value))


def vector_element(value, index) -> ColumnExpression:
    """Declare selection of one component by a zero-based or negative index."""
    return _scalar_call("VECTOR_ELEMENT", _list_operand(value), _vector_index(index))


def vector_slice(value, start, end=...) -> ColumnExpression:
    """Declare a start-inclusive, end-exclusive dense vector slice."""
    arguments = (_list_operand(value), _vector_index(start))
    if end is ...:
        return _scalar_call("VECTOR_SLICE", *arguments)
    return _scalar_call("VECTOR_SLICE", *arguments, _vector_index(end))


def vector_dot(left, right) -> ColumnExpression:
    """Declare native dot product between two dense vectors."""
    return _scalar_call("VECTOR_DOT", _list_operand(left), _list_operand(right))


def vector_l2_distance(left, right) -> ColumnExpression:
    """Declare native Euclidean distance between two dense vectors."""
    return _scalar_call("VECTOR_L2_DISTANCE", _list_operand(left), _list_operand(right))


def vector_cosine_similarity(left, right) -> ColumnExpression:
    """Declare native cosine similarity between two dense vectors."""
    return _scalar_call("VECTOR_COSINE_SIMILARITY", _list_operand(left), _list_operand(right))


def vector_norm(value) -> ColumnExpression:
    """Declare the Euclidean norm of a dense vector."""
    return _scalar_call("VECTOR_NORM", _list_operand(value))


def vector_normalize(value) -> ColumnExpression:
    """Declare dense vector normalization to F64 components."""
    return _scalar_call("VECTOR_NORMALIZE", _list_operand(value))


def vector_quantize_int8(value) -> ColumnExpression:
    """Encode a selected dense list as a derived affine Int8 column."""
    return _scalar_call("VECTOR_QUANTIZE_INT8", _list_operand(value))


def vector_dequantize_int8(value) -> ColumnExpression:
    """Reconstruct Float64 values from per-vector Int8 codes and Float32 scales."""
    return _scalar_call("VECTOR_DEQUANTIZE_INT8", _list_operand(value))
