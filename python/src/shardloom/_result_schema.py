"""Decode pinned native result metadata at explicit Python output boundaries.

This adapter performs no query execution. JSON row reports keep their documented
transport values; typed conversions use the schema delivered by that execution.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
from typing import TYPE_CHECKING as _TYPE_CHECKING, Any

from .errors import ShardLoomProtocolError
from . import _extension_ids as _ids
from ._exports import deferred_exports as _deferred_exports

_PRIMITIVES = {
    "i8": "int8", "i16": "int16", "i32": "int32", "i64": "int64",
    "u8": "uint8", "u16": "uint16", "u32": "uint32", "u64": "uint64",
    "f16": "float16", "f32": "float32", "f64": "float64",
}


@dataclass(frozen=True, slots=True)
class ResultType:
    name: str
    nullable: bool
    parameters: tuple[Any, ...] = ()

    @property
    def label(self) -> str:
        if self.name == "fixed_shape_tensor":
            return f"fixed_shape_tensor<{self.parameters[0].label},{dict(self.parameters[2])['shape']}>"
        if self.name == "variable_shape_tensor":
            from . import _variable_tensor
            storage, _ = self.parameters
            rank = _variable_tensor.storage_rank(storage)
            return f"variable_shape_tensor<{storage.parameters[0][1].parameters[0].label},{rank}>"
        if self.name == "decimal128":
            return f"decimal128({self.parameters[0]},{self.parameters[1]})"
        if self.name in {"list", "fixed_size_list", "embedding"}:
            child = self.parameters[0].label
            return f"list<{child}>" if self.name == "list" else f"{self.name}<{child},{self.parameters[1]}>"
        return self.name


def schema_fields(raw: str, encoding: str) -> tuple[tuple[str, ResultType], ...]:
    if encoding != "vortex.dtype.serde.v1":
        raise ShardLoomProtocolError(f"unsupported native result schema format: {encoding!r}")
    try:
        result = _dtype(json.loads(raw), 0)
        if result.name != "struct":
            raise ValueError("a result requires an ordered struct schema")
        return result.parameters
    except (ValueError, TypeError, KeyError, IndexError, RecursionError) as error:
        raise ShardLoomProtocolError(f"invalid native result schema: {error}") from error


def _dtype(wire: Any, depth: int) -> ResultType:
    if depth > 64:
        raise ValueError("more than 64 nested schema levels")
    if wire == "Null":
        return ResultType("null", True)
    if not isinstance(wire, dict) or len(wire) != 1:
        raise ValueError("a native dtype must contain one variant")
    kind, payload = next(iter(wire.items()))
    if kind in {"Bool", "Utf8", "Binary", "Variant"}:
        if type(payload) is not bool:
            raise ValueError("invalid scalar nullability")
        return ResultType({"Bool": "bool", "Utf8": "utf8", "Binary": "binary", "Variant": "variant"}[kind], payload)
    if kind == "Extension":
        if not isinstance(payload, dict):
            raise ValueError("invalid extension dtype parameters")
        storage = _dtype(payload["storage_dtype"], depth + 1)
        if payload.get("id") in _ids.SPATIAL_IDS.values():
            from . import _spatial
            raw = payload.get("metadata")
            if (set(payload) != {"id", "metadata", "storage_dtype"} or not isinstance(raw, list)
                    or any(type(byte) is not int or not 0 <= byte <= 255 for byte in raw)):
                raise ValueError("spatial metadata requires UTF8 bytes")
            name = next(name for name, identity in _ids.SPATIAL_IDS.items() if identity == payload["id"])
            metadata = _spatial.decode_metadata(bytes(raw).decode("utf-8"))
            _spatial.validate_storage(name, storage)
            return ResultType(name, storage.nullable, (storage, metadata))
        if payload.get("id") == "vortex.uuid":
            if (set(payload) != {"id", "metadata", "storage_dtype"}
                    or payload.get("metadata") != []
                    or storage.name != "fixed_size_list" or storage.parameters[1] != 16
                    or storage.parameters[0] != ResultType("uint8", False)):
                raise ValueError("UUID requires empty metadata and sixteen nonnullable UInt8 bytes")
            return ResultType("uuid", storage.nullable)
        if payload.get("id") in _ids.VECTOR_IDS.values():
            from . import _vector
            raw = payload.get("metadata")
            if (set(payload) != {"id", "metadata", "storage_dtype"} or not isinstance(raw, list)
                    or any(type(byte) is not int or not 0 <= byte <= 255 for byte in raw)):
                raise ValueError("vector metadata requires UTF8 bytes")
            name = next(name for name, identity in _ids.VECTOR_IDS.items() if identity == payload["id"])
            metadata = _vector.decode_metadata(name, bytes(raw).decode("utf-8"))
            if list(_vector.metadata_json(metadata).encode("utf-8")) != raw:
                raise ValueError("native vector metadata requires its canonical encoding")
            _vector.storage_fields(name, storage, metadata)
            return ResultType(name, storage.nullable, (storage, metadata))
        if payload.get("id") == _ids.BINARY_OBJECT_ID:
            raw = payload.get("metadata")
            if (set(payload) != {"id", "metadata", "storage_dtype"}
                    or not isinstance(raw, list)
                    or any(type(byte) is not int for byte in raw)
                    or raw != list(_ids.BINARY_OBJECT_METADATA)):
                raise ValueError("binary_object requires canonical version 1 metadata bytes")
            if storage.name != "binary":
                raise ValueError("binary_object storage must be Binary")
            return ResultType("binary_object", storage.nullable)
        if payload.get("id") == _ids.EMBEDDING_ID:
            from ._embedding import decode_metadata, metadata_json
            raw = payload.get("metadata")
            if (set(payload) != {"id", "metadata", "storage_dtype"} or not isinstance(raw, list)
                    or any(type(byte) is not int or not 0 <= byte <= 255 for byte in raw)):
                raise ValueError("embedding metadata requires UTF8 bytes")
            if (storage.name != "fixed_size_list" or storage.parameters[1] <= 0
                    or storage.parameters[0].name not in {"float16", "float32", "float64"}):
                raise ValueError("invalid embedding storage")
            metadata = decode_metadata(bytes(raw).decode("utf-8"))
            if list(metadata_json(metadata).encode("utf-8")) != raw:
                raise ValueError("native embedding metadata requires its canonical encoding")
            return ResultType("embedding", storage.nullable, (*storage.parameters, metadata))
        if payload.get("id") == _ids.FIXED_TENSOR_ID:
            from . import _tensor
            raw = payload.get("metadata")
            if (set(payload) != {"id", "metadata", "storage_dtype"} or not isinstance(raw, list)
                    or any(type(byte) is not int or not 0 <= byte <= 255 for byte in raw)):
                raise ValueError("tensor metadata requires UTF8 bytes")
            metadata = _tensor.decode_metadata(bytes(raw).decode("utf-8"))
            if list(_tensor.metadata_json(metadata).encode("utf-8")) != raw:
                raise ValueError("native tensor metadata requires its canonical encoding")
            if (storage.name != "fixed_size_list"
                    or storage.parameters[0].name not in _tensor.ELEMENT_TYPES
                    or storage.parameters[1] != _tensor.shape_size(dict(metadata)["shape"])):
                raise ValueError("invalid tensor storage or shape product")
            return ResultType("fixed_shape_tensor", storage.nullable, (*storage.parameters, metadata))
        if payload.get("id") == _ids.VARIABLE_TENSOR_ID:
            from . import _variable_tensor
            raw = payload.get("metadata")
            if (set(payload) != {"id", "metadata", "storage_dtype"} or not isinstance(raw, list)
                    or any(type(byte) is not int or not 0 <= byte <= 255 for byte in raw)):
                raise ValueError("variable tensor metadata requires UTF8 bytes")
            rank = _variable_tensor.storage_rank(storage)
            metadata = _variable_tensor.decode_metadata(bytes(raw).decode("utf-8"), rank)
            if list(_variable_tensor.metadata_json(metadata).encode("utf-8")) != raw:
                raise ValueError("native variable tensor metadata requires its canonical encoding")
            return ResultType("variable_shape_tensor", storage.nullable, (storage, metadata))
        from ._temporal import decode_temporal_dtype
        if name := decode_temporal_dtype(payload, storage.name, storage.nullable):
            return ResultType(name, storage.nullable)
        raise ValueError(f"unsupported result extension: {payload.get('id')!r}")
    if not isinstance(payload, list) or len(payload) != (3 if kind == "FixedSizeList" else 2):
        raise ValueError("invalid native dtype parameters")
    if type(payload[-1]) is not bool:
        raise ValueError("invalid dtype nullability")
    nullable = payload[-1]
    if kind == "Primitive":
        return ResultType(_PRIMITIVES[payload[0]], nullable)
    if kind == "Decimal":
        precision, scale = payload[0]["precision"], payload[0]["scale"]
        if type(precision) is not int or type(scale) is not int or not 1 <= precision <= 38 or not 0 <= scale <= precision:
            raise ValueError("unsupported decimal result domain")
        return ResultType("decimal128", nullable, (precision, scale))
    if kind in {"List", "FixedSizeList"}:
        child = _dtype(payload[0], depth + 1)
        if kind == "List":
            return ResultType("list", nullable, (child,))
        size = payload[1]
        if type(size) is not int or size < 0:
            raise ValueError("invalid fixed-size list width")
        return ResultType("fixed_size_list", nullable, (child, size))
    if kind == "Struct":
        names, dtypes = payload[0]["names"], payload[0]["dtypes"]
        if (not isinstance(names, list) or not isinstance(dtypes, list) or len(names) != len(dtypes)
                or any(not isinstance(name, str) or not name for name in names) or len(set(names)) != len(names)):
            raise ValueError("invalid ordered result fields")
        return ResultType("struct", nullable, tuple((name, _dtype(dtype, depth + 1)) for name, dtype in zip(names, dtypes)))
    raise ValueError(f"unsupported native result dtype: {kind}")


# Keep the schema owner independent of row and Arrow conversion. Public
# type hints and pickles continue to resolve ResultType in this module.
if _TYPE_CHECKING:
    from ._result_values import (
        _arrow_field as _arrow_field, _arrow_type as _arrow_type, _contains_uuid as _contains_uuid,
        arrow_table as arrow_table, arrow_table_python_rows as arrow_table_python_rows,
        python_rows as python_rows, temporal_python_value as temporal_python_value,
    )

__getattr__, __dir__, __all__ = _deferred_exports(
    globals(),
    dict.fromkeys((
        "_arrow_field", "_arrow_type", "_contains_uuid", "arrow_table", "arrow_table_python_rows",
        "python_rows", "temporal_python_value",
    ), "_result_values"),
)
