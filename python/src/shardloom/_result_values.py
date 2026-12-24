# SPDX-License-Identifier: Apache-2.0
"""Logical values and Arrow types for explicit conversion of typed report data."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal
import math
from typing import Any, Callable, Mapping, Sequence

from . import _extension_ids as _ids
from ._result_schema import ResultType
from ._temporal import temporal_parts, validate_temporal_ticks, arrow_temporal_type
from .errors import ShardLoomProtocolError


def python_rows(rows: Sequence[Mapping[str, Any]], fields: Sequence[tuple[str, ResultType]],
                *, temporal_objects: bool = True, variant_scalars: bool = True) -> list[dict[str, Any]]:
    names = tuple(name for name, _ in fields)
    result = []
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != set(names):
            raise ShardLoomProtocolError("native result values do not match their ordered schema")
        result.append({name: _python_value(row[name], dtype, temporal_objects, variant_scalars)
                       for name, dtype in fields})
    return result


def _python_value(value: Any, dtype: ResultType, temporal: bool, variant_scalars: bool) -> Any:
    if value is None:
        if not dtype.nullable:
            raise ShardLoomProtocolError("NULL value in a nonnullable native result field")
        return None
    try:
        if dtype.name == "binary_object":
            raise ValueError("managed binary object values are unavailable in diagnostic JSON rows; use typed native row export")
        if dtype.name == "variant":
            # Legacy mixed-MELT rows already contain rendered JSON scalars.
            # Returning those values does not reconstruct a Variant encoding.
            if variant_scalars and type(value) in {bool, int, float, str}:
                return value
            raise ValueError("Variant encodings are unavailable in diagnostic JSON rows; use native Arrow export")
        if dtype.name == "null":
            raise ValueError("a null dtype requires a NULL value")
        if dtype.name == "uuid":
            import uuid
            if not isinstance(value, str):
                raise ValueError("UUID result requires a canonical hyphenated string")
            result = uuid.UUID(value)
            if str(result) != value:
                raise ValueError("UUID result requires a canonical hyphenated string")
            return result
        if dtype.name == "bool" and type(value) is not bool:
            raise ValueError("boolean result requires a JSON boolean")
        if dtype.name.startswith(("int", "uint")):
            signed = dtype.name.startswith("int")
            width = int(dtype.name[3:] if signed else dtype.name[4:])
            minimum, maximum = (-(1 << (width - 1)), (1 << (width - 1)) - 1) if signed else (0, (1 << width) - 1)
            if type(value) is not int or not minimum <= value <= maximum:
                raise ValueError("integer result is outside its declared domain")
        if dtype.name.startswith("float") and (type(value) not in {int, float} or not math.isfinite(value)):
            raise ValueError("floating result requires a finite number")
        if dtype.name == "utf8" and not isinstance(value, str):
            raise ValueError("UTF8 result requires a string")
        if dtype.name == "binary":
            if not isinstance(value, str) or len(value) % 2 or any(digit not in "0123456789abcdefABCDEF" for digit in value):
                raise ValueError("binary result requires hexadecimal bytes")
            return bytes.fromhex(value)
        if dtype.name == "decimal128":
            precision, scale = dtype.parameters
            prefix = f"decimal128({precision},{scale}):"
            if not isinstance(value, str) or not value.startswith(prefix):
                raise ValueError("decimal payload does not match its result dtype")
            digits = value[len(prefix):].removeprefix("-")
            if not digits or not digits.isascii() or not digits.isdecimal() or len(digits) > precision:
                raise ValueError("decimal coefficient exceeds its declared precision")
            coefficient = int(value[len(prefix):])
            return Decimal((int(coefficient < 0), tuple(int(digit) for digit in str(abs(coefficient))), -scale))
        if parts := temporal_parts(dtype.name):
            try:
                value = validate_temporal_ticks(dtype.name, value)
            except (TypeError, ValueError) as error:
                raise ValueError(f"temporal result requires an integer in its declared domain: {error}") from error
            return temporal_python_value(value, parts) if temporal else value
        if dtype.name in {"list", "fixed_size_list", "embedding", "fixed_shape_tensor"}:
            if not isinstance(value, list) or (dtype.name != "list" and len(value) != dtype.parameters[1]):
                raise ValueError("invalid native list payload")
            return [_python_value(item, dtype.parameters[0], temporal, variant_scalars) for item in value]
        if dtype.name in _ids.VECTOR_KINDS:
            from . import _vector
            storage, metadata = dtype.parameters
            _vector.validate_value(dtype.name, value, storage, metadata)
            return _python_value(value, storage, temporal, variant_scalars)
        if dtype.name in _ids.SPATIAL_KINDS:
            from . import _spatial
            _spatial.validate_value(dtype.name, value)
            return _python_value(value, dtype.parameters[0], temporal, variant_scalars)
        if dtype.name == "variable_shape_tensor":
            from . import _variable_tensor
            storage, metadata = dtype.parameters
            _variable_tensor.validate_value(value, storage, metadata)
            return _python_value(value, storage, temporal, variant_scalars)
        if dtype.name == "struct":
            return python_rows([value], dtype.parameters, temporal_objects=temporal,
                               variant_scalars=variant_scalars)[0]
        return value
    except (ValueError, TypeError, OverflowError) as error:
        raise ShardLoomProtocolError(f"native {dtype.label} value cannot be converted: {error}") from error


def arrow_table(rows: Sequence[Mapping[str, Any]], fields: Sequence[tuple[str, ResultType]], pyarrow: Any) -> Any:
    schema = pyarrow.schema([_arrow_field(name, dtype, pyarrow)
                             for name, dtype in fields])
    converted = python_rows(rows, fields, temporal_objects=False, variant_scalars=False)
    if not any(_contains_uuid(dtype) for _, dtype in fields):
        return pyarrow.Table.from_pylist(converted, schema=schema)
    # PyArrow's Python-object converter does not build nested UUID extensions.
    # This is explicit diagnostic-result conversion, never native execution.
    arrays = [_arrow_array([row[name] for row in converted], dtype, pyarrow)
              for name, dtype in fields]
    return pyarrow.Table.from_arrays(arrays, schema=schema)


def _contains_uuid(dtype: ResultType) -> bool:
    if dtype.name == "struct":
        return any(_contains_uuid(child) for _, child in dtype.parameters)
    if dtype.name in {"list", "fixed_size_list"}:
        return _contains_uuid(dtype.parameters[0])
    return dtype.name == "uuid"


def _arrow_array(values: Sequence[Any], dtype: ResultType, pyarrow: Any) -> Any:
    arrow_type = _arrow_type(dtype, pyarrow)
    if dtype.name == "uuid":
        storage = pyarrow.array([None if value is None else value.bytes for value in values],
                                type=pyarrow.binary(16))
        return pyarrow.ExtensionArray.from_storage(arrow_type, storage)
    if not _contains_uuid(dtype):
        return pyarrow.array(values, type=arrow_type)
    nulls = pyarrow.array([value is None for value in values], type=pyarrow.bool_())
    if dtype.name == "struct":
        children = [_arrow_array([None if value is None else value[name] for value in values], child, pyarrow)
                    for name, child in dtype.parameters]
        return pyarrow.StructArray.from_arrays(children, fields=list(arrow_type), mask=nulls)
    if dtype.name == "list":
        offsets = [0]
        flattened = []
        for value in values:
            if value is not None:
                flattened.extend(value)
            offsets.append(len(flattened))
        child = _arrow_array(flattened, dtype.parameters[0], pyarrow)
        return pyarrow.ListArray.from_arrays(pyarrow.array(offsets, type=pyarrow.int32()), child,
                                             type=arrow_type, mask=nulls)
    # A fixed-size list needs its explicit parent length even at width zero.
    size = dtype.parameters[1]
    child = _arrow_array([item for value in values for item in (value if value is not None else [None] * size)],
                         dtype.parameters[0], pyarrow)
    validity = pyarrow.array([value is not None for value in values], type=pyarrow.bool_()).buffers()[1]
    return pyarrow.Array.from_buffers(arrow_type, len(values), [validity], children=[child],
                                      null_count=sum(value is None for value in values))


def _arrow_field(name: str, dtype: ResultType, pyarrow: Any) -> Any:
    metadata = None
    if dtype.name in _ids.SPATIAL_KINDS:
        metadata = {b"ARROW:extension:name": _ids.SPATIAL_IDS[dtype.name].encode("utf-8")}
        if dtype.parameters[1] != "{}":
            metadata[b"ARROW:extension:metadata"] = dtype.parameters[1].encode("utf-8")
    if dtype.name in _ids.VECTOR_KINDS:
        from . import _vector
        metadata = {b"ARROW:extension:name": _ids.VECTOR_IDS[dtype.name].encode("utf-8"),
                    b"ARROW:extension:metadata": _vector.metadata_json(dtype.parameters[1]).encode("utf-8")}
    elif dtype.name == "fixed_shape_tensor":
        from . import _tensor
        metadata = {b"ARROW:extension:name": _tensor.ARROW_EXTENSION_ID.encode("utf-8"),
                    b"ARROW:extension:metadata": _tensor.metadata_json(dtype.parameters[2]).encode("utf-8")}
    elif dtype.name == "variable_shape_tensor":
        from . import _variable_tensor
        metadata = {b"ARROW:extension:name": _variable_tensor.ARROW_EXTENSION_ID.encode("utf-8"),
                    b"ARROW:extension:metadata": _variable_tensor.metadata_json(dtype.parameters[1]).encode("utf-8")}
    elif dtype.name == "embedding":
        from ._embedding import metadata_json
        metadata = {b"ARROW:extension:name": _ids.EMBEDDING_ID.encode("utf-8"),
                    b"ARROW:extension:metadata": metadata_json(dtype.parameters[2]).encode("utf-8")}
    elif dtype.name == "binary_object":
        metadata = {b"ARROW:extension:name": _ids.BINARY_OBJECT_ID.encode("utf-8"),
                    b"ARROW:extension:metadata": _ids.BINARY_OBJECT_METADATA}
    elif dtype.name == "variant":
        metadata = {b"ARROW:extension:name": b"arrow.parquet.variant",
                    b"ARROW:extension:metadata": b""}
    return pyarrow.field(name, _arrow_type(dtype, pyarrow), nullable=dtype.nullable, metadata=metadata)


def _arrow_type(dtype: ResultType, pyarrow: Any) -> Any:
    if dtype.name in _ids.SPATIAL_KINDS:
        return _arrow_type(dtype.parameters[0], pyarrow)
    if dtype.name == "variable_shape_tensor" or dtype.name in _ids.VECTOR_KINDS:
        return _arrow_type(dtype.parameters[0], pyarrow)
    if dtype.name == "struct":
        return pyarrow.struct([_arrow_field(name, child, pyarrow)
                              for name, child in dtype.parameters])
    if dtype.name in {"list", "fixed_size_list", "embedding", "fixed_shape_tensor"}:
        child = dtype.parameters[0]
        field = _arrow_field("item", child, pyarrow)
        return pyarrow.list_(field, dtype.parameters[1]) if dtype.name != "list" else pyarrow.list_(field)
    if dtype.name == "decimal128":
        return pyarrow.decimal128(*dtype.parameters)
    if (temporal := arrow_temporal_type(dtype.name, pyarrow)) is not None:
        return temporal
    if dtype.name == "variant":
        return pyarrow.struct([pyarrow.field("metadata", pyarrow.binary(), nullable=False),
                               pyarrow.field("value", pyarrow.binary(), nullable=True)])
    name = {"bool": "bool_", "utf8": "string", "binary_object": "binary"}.get(dtype.name, dtype.name)
    return getattr(pyarrow, name)()


def temporal_python_value(value: int, parts: tuple[str, str | None, str | None]) -> Any:
    """Keep exact ticks when Python objects cannot preserve the logical value.

    Zoned values retain ticks and their schema instead of consulting the host
    timezone database. Native temporal formatting supplies pinned-zone text.
    """
    family, unit, zone = parts
    try:
        if family in {"date32", "date64"}:
            days = value if family == "date32" else value // 86_400_000
            return dt.date(1970, 1, 1) + dt.timedelta(days=days)
        if zone is not None or (unit == "ns" and value % 1_000):
            return value
        micros = value // 1_000 if unit == "ns" else value * {"s": 1_000_000, "ms": 1_000, "us": 1}[unit]
        if family == "duration":
            return dt.timedelta(microseconds=micros)
        date = dt.datetime(1970, 1, 1) + dt.timedelta(microseconds=micros)
        return date.time() if family == "time" else date
    except OverflowError:
        return value


def _needs_arrow_custom_conversion(dtype: ResultType) -> bool:
    if temporal_parts(dtype.name) is not None or dtype.name == "uuid":
        return True
    if dtype.name in {"list", "fixed_size_list", "embedding", "fixed_shape_tensor", "variable_shape_tensor"}:
        return _needs_arrow_custom_conversion(dtype.parameters[0])
    if dtype.name in _ids.VECTOR_KINDS or dtype.name in _ids.SPATIAL_KINDS:
        return _needs_arrow_custom_conversion(dtype.parameters[0])
    if dtype.name == "struct":
        return any(_needs_arrow_custom_conversion(child) for _, child in dtype.parameters)
    return False


_TemporalValue = Callable[[int, tuple[str, str | None, str | None]], Any]


def _arrow_array_python_values(
    array: Any, dtype: ResultType, pyarrow: Any, temporal_value: _TemporalValue,
) -> list[Any]:
    if isinstance(array, pyarrow.ChunkedArray):
        values: list[Any] = []
        for chunk in array.chunks:
            values.extend(_arrow_array_python_values(chunk, dtype, pyarrow, temporal_value))
        return values
    if not _needs_arrow_custom_conversion(dtype):
        return array.to_pylist()
    if pyarrow.types.is_dictionary(array.type):
        array = array.dictionary_decode()
    if isinstance(array, pyarrow.ExtensionArray):
        array = array.storage
    if pyarrow.types.is_null(array.type):
        return [None] * len(array)
    if dtype.name == "variable_shape_tensor" or dtype.name in _ids.VECTOR_KINDS or dtype.name in _ids.SPATIAL_KINDS:
        return _arrow_array_python_values(array, dtype.parameters[0], pyarrow, temporal_value)
    if dtype.name == "uuid":
        import uuid
        return [
            None if raw is None else (raw if isinstance(raw, uuid.UUID) else uuid.UUID(bytes=raw))
            for raw in array.to_pylist()
        ]
    if parts := temporal_parts(dtype.name):
        int_type = pyarrow.int32() if array.type.bit_width == 32 else pyarrow.int64()
        return [
            None if raw is None else temporal_value(raw, parts)
            for raw in array.view(int_type).to_pylist()
        ]
    if dtype.name == "list":
        n = len(array)
        if n == 0:
            return []
        offsets = array.offsets.to_pylist()
        base = offsets[0]
        child_slice = array.values.slice(base, offsets[-1] - base)
        child_values = _arrow_array_python_values(child_slice, dtype.parameters[0], pyarrow, temporal_value)
        valid = array.is_valid().to_pylist()
        return [
            None if not valid[idx] else child_values[offsets[idx] - base : offsets[idx + 1] - base]
            for idx in range(n)
        ]
    if dtype.name in {"fixed_size_list", "embedding", "fixed_shape_tensor"}:
        n = len(array)
        if n == 0:
            return []
        size = dtype.parameters[1]
        valid = array.is_valid().to_pylist()
        if size == 0:
            return [[] if ok else None for ok in valid]
        child_slice = array.values.slice(array.offset * size, n * size)
        child_values = _arrow_array_python_values(child_slice, dtype.parameters[0], pyarrow, temporal_value)
        return [
            None if not valid[idx] else child_values[idx * size : (idx + 1) * size]
            for idx in range(n)
        ]
    if dtype.name == "struct":
        n = len(array)
        if n == 0:
            return []
        valid = array.is_valid().to_pylist()
        children = [
            (name, _arrow_array_python_values(array.field(idx), child, pyarrow, temporal_value))
            for idx, (name, child) in enumerate(dtype.parameters)
        ]
        return [
            None if not valid[row_idx] else {name: col_values[row_idx] for name, col_values in children}
            for row_idx in range(n)
        ]
    return array.to_pylist()


def arrow_table_python_rows(
    table: Any,
    fields: Sequence[tuple[str, ResultType]],
    pyarrow: Any,
    *,
    temporal_value: _TemporalValue = temporal_python_value,
) -> list[dict[str, Any]]:
    if not any(_needs_arrow_custom_conversion(dtype) for _, dtype in fields):
        return table.to_pylist()
    columns = [
        (name, _arrow_array_python_values(table.column(idx), dtype, pyarrow, temporal_value))
        for idx, (name, dtype) in enumerate(fields)
    ]
    return [
        {name: values[row_idx] for name, values in columns}
        for row_idx in range(table.num_rows)
    ]
