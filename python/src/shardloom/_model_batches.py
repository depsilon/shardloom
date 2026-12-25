# SPDX-License-Identifier: Apache-2.0
"""One typed, columnar delivery boundary for query results and dataset consumers."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from contextlib import closing
from dataclasses import field as dataclass_field
from typing import Any

from ._ai_contract import AIWorkflowBoundaryError, _validate_identifier
from ._compat import dataclass


_ALLOWED_NULL_POLICIES = frozenset({"error", "allow", "drop_rows"})


def _require_cpu(device: str) -> str:
    normalized = str(device).strip().lower()
    if normalized != "cpu":
        raise AIWorkflowBoundaryError(
            "SL_AI_UNSUPPORTED_DEVICE",
            f"device={device!r} is unsupported; current ShardLoom AI batch delivery executes on 'cpu' only",
            suggested_next_step="Set device='cpu' and perform any downstream accelerator copy explicitly.",
        )
    return "cpu"


@dataclass(frozen=True, slots=True)
class TypedBatchSpec:
    """Explicit schema, shape, null, mutability, and CPU ownership contract."""

    feature_columns: tuple[str, ...]
    label_columns: tuple[str, ...] = ()
    id_column: str | None = None
    expected_shapes: Mapping[str, tuple[int, ...]] = dataclass_field(default_factory=dict)
    expected_dtypes: Mapping[str, str] = dataclass_field(default_factory=dict)
    allow_cast: bool = False
    null_policy: str = "error"
    writable: bool = False
    device: str = "cpu"

    def __post_init__(self) -> None:
        if (not isinstance(self.expected_dtypes, Mapping) or not isinstance(self.expected_shapes, Mapping)
                or type(self.writable) is not bool or type(self.allow_cast) is not bool):
            raise AIWorkflowBoundaryError(
                "SL_AI_INVALID_BATCH_SPEC", "expected mappings for constraints and boolean cast and write policies"
            )
        object.__setattr__(self, "expected_dtypes", dict(self.expected_dtypes))
        shapes = {}
        for name, shape in self.expected_shapes.items():
            if not isinstance(shape, (tuple, list)) or any(type(i) is not int or i < 0 for i in shape):
                raise AIWorkflowBoundaryError("SL_AI_INVALID_SHAPE", f"invalid tensor dimensions for {name!r}")
            shapes[name] = tuple(shape)
        object.__setattr__(self, "expected_shapes", shapes)
        if isinstance(self.feature_columns, str) or isinstance(self.label_columns, str):
            raise AIWorkflowBoundaryError("SL_AI_INVALID_BATCH_SPEC", "supply column names as a sequence")
        object.__setattr__(self, "feature_columns", tuple(self.feature_columns))
        object.__setattr__(self, "label_columns", tuple(self.label_columns))
        if not self.feature_columns:
            raise AIWorkflowBoundaryError(
                "SL_AI_INVALID_BATCH_SPEC",
                "TypedBatchSpec requires at least one feature column",
            )
        for col in self.feature_columns:
            _validate_identifier(col, "feature column")
        for col in self.label_columns:
            _validate_identifier(col, "label column")
        if self.id_column is not None:
            _validate_identifier(self.id_column, "id_column")
        if (len(set(self.feature_columns)) != len(self.feature_columns)
                or len(set(self.label_columns)) != len(self.label_columns)
                or set(self.expected_dtypes).union(self.expected_shapes).difference(self.selected_columns)):
            raise AIWorkflowBoundaryError(
                "SL_AI_INVALID_BATCH_SPEC", "duplicate column or constraint for a column outside this batch"
            )
        if self.null_policy not in _ALLOWED_NULL_POLICIES:
            raise AIWorkflowBoundaryError(
                "SL_AI_INVALID_NULL_POLICY",
                f"invalid null_policy={self.null_policy!r}; expected one of {sorted(_ALLOWED_NULL_POLICIES)}",
            )
        object.__setattr__(self, "device", _require_cpu(self.device))

    @property
    def selected_columns(self) -> tuple[str, ...]:
        ordered: list[str] = []
        if self.id_column is not None:
            ordered.append(self.id_column)
        for col in self.feature_columns:
            if col not in ordered:
                ordered.append(col)
        for col in self.label_columns:
            if col not in ordered:
                ordered.append(col)
        return tuple(ordered)


@dataclass(frozen=True, slots=True)
class ModelReadyBatch:
    """Typed CPU batch. Treat shared data as read-only.

    The copied flag records an exclusive handoff copy. Casts, combining
    slices and sample selection can independently allocate Arrow buffers.
    """

    batch_index: int
    num_rows: int
    feature_columns: tuple[str, ...]
    label_columns: tuple[str, ...]
    id_column: str | None
    features: Mapping[str, Any]
    labels: Mapping[str, Any]
    ids: Any | None
    record_batch: Any
    device: str
    ownership: str
    writable: bool
    copied: bool
    python_rows_constructed: bool = False
    fallback_attempted: bool = False
    external_engine_invoked: bool = False

    def writable_feature_buffers(self, column: str) -> list[bytearray]:
        """Return writable bytearray copies of feature value buffers when writable=True."""

        if not self.writable:
            raise AIWorkflowBoundaryError(
                "SL_AI_READONLY_BATCH",
                f"batch feature {column!r} has shared read-only ownership; request writable=True to mutate",
            )
        if column not in self.features:
            raise AIWorkflowBoundaryError(
                "SL_AI_MISSING_COLUMN",
                f"unknown feature column {column!r}",
            )
        arr = self.features[column]
        target = arr.values if hasattr(arr, "values") else arr
        return [bytearray(b) for b in target.buffers()[1:] if b is not None]


def _vector_type(dtype: Any, pa: Any) -> bool:
    return (pa.types.is_list(dtype) or pa.types.is_large_list(dtype)
            or pa.types.is_fixed_size_list(dtype))


def _project(batch: Any, spec: TypedBatchSpec, pa: Any) -> Any:
    """Restore fixed tensor storage and retain its declared axes at the edge."""
    from ._tensor import ARROW_EXTENSION_ID, metadata_json, normalize_metadata

    arrays, fields = [], []
    for name in spec.selected_columns:
        indices = batch.schema.get_all_field_indices(name)
        if not indices:
            raise AIWorkflowBoundaryError(
                "SL_AI_MISSING_COLUMN", f"declared column {name!r} absent from query result schema"
            )
        if len(indices) != 1:
            raise AIWorkflowBoundaryError("SL_AI_INVALID_BATCH_SPEC", f"ambiguous result column {name!r}")
        field = batch.schema.field(indices[0])
        value = batch.column(indices[0])
        if getattr(value.type, "extension_name", None) == ARROW_EXTENSION_ID:
            dtype = value.type
            axes = {key: getattr(dtype, key) for key in ("shape", "permutation", "dim_names")
                    if getattr(dtype, key) is not None}
            metadata = dict(field.metadata or {})
            metadata[b"ARROW:extension:name"] = ARROW_EXTENSION_ID.encode()
            metadata[b"ARROW:extension:metadata"] = metadata_json(normalize_metadata(axes)).encode()
            value = value.storage
            field = field.with_type(value.type).with_metadata(metadata)
        arrays.append(value)
        fields.append(field)
    return pa.RecordBatch.from_arrays(arrays, schema=pa.schema(fields, metadata=batch.schema.metadata))


def _valid_rows(projected: Any, policy: str, pa: Any) -> Any:
    if policy == "allow":
        return projected
    keep = None
    drop = policy == "drop_rows"
    if drop and any(col.null_count for col in projected.columns):
        # Remove parent nulls first. Their physical child ranges can be
        # nonempty, but do not participate in the logical vector.
        projected = projected.drop_null()
    for name, col in zip(projected.schema.names, projected.columns):
        if col.null_count:
            raise AIWorkflowBoundaryError(
                "SL_AI_NULL_POLICY_VIOLATION", f"column {name!r} contains nulls under null_policy='error'"
            )
        if _vector_type(col.type, pa) and col.values.null_count:
            import pyarrow.compute as pc

            elements = pc.list_flatten(col)
            if not elements.null_count:
                continue
            if not drop:
                raise AIWorkflowBoundaryError(
                    "SL_AI_NULL_POLICY_VIOLATION", f"column {name!r} contains null vector elements"
                )
            parents = pc.list_parent_indices(col).filter(pc.is_null(elements))
            rejected = pc.is_in(pa.array(range(len(col)), type=parents.type), value_set=parents)
            keep = pc.invert(rejected) if keep is None else pc.and_(keep, pc.invert(rejected))
    return projected if keep is None else projected.filter(keep)


def _require_shape(col: Any, field: Any, shape: tuple[int, ...], pa: Any) -> Any:
    from ._tensor import ARROW_EXTENSION_ID, decode_metadata, shape_size

    metadata = field.metadata or {}
    if metadata.get(b"ARROW:extension:name") == ARROW_EXTENSION_ID.encode():
        try:
            axes = decode_metadata(metadata[b"ARROW:extension:metadata"].decode())
            declared = dict(axes)["shape"]
            if (tuple(shape) != declared or not pa.types.is_fixed_size_list(col.type)
                    or shape_size(shape) != col.type.list_size):
                raise ValueError("tensor shape differs")
        except (KeyError, ValueError, TypeError) as error:
            raise AIWorkflowBoundaryError(
                "SL_AI_INVALID_SHAPE", f"column {field.name!r} cannot satisfy tensor shape {shape!r}"
            ) from error
        return col
    if (not isinstance(shape, (list, tuple)) or len(shape) != 1
            or type(shape[0]) is not int or shape[0] <= 0 or not _vector_type(col.type, pa)):
        raise AIWorkflowBoundaryError(
            "SL_AI_INVALID_SHAPE", f"column {field.name!r} requires a positive vector width, got {shape!r}"
        )
    if pa.types.is_fixed_size_list(col.type):
        if col.type.list_size == shape[0]:
            return col
    else:
        # The cast respects offsets, declared nullability and parent validity.
        try:
            return col.cast(pa.list_(col.type.value_field, shape[0]))
        except (pa.ArrowInvalid, OverflowError, ValueError) as error:
            raise AIWorkflowBoundaryError(
                "SL_AI_INVALID_SHAPE", f"column {field.name!r} does not have uniform width {shape[0]}"
            ) from error
    raise AIWorkflowBoundaryError(
        "SL_AI_INVALID_SHAPE", f"column {field.name!r} has width {col.type.list_size}, expected {shape[0]}"
    )


def _typed_column(column: Any, name: str, requested: str, allow_cast: bool, pa: Any) -> Any:
    target = str(requested).strip().lower()
    if target not in {"float16", "float32", "float64", "int8", "int16", "int32", "int64",
                      "uint8", "uint16", "uint32", "uint64", "bool", "string", "utf8", "binary"}:
        raise AIWorkflowBoundaryError(
            "SL_AI_INVALID_DTYPE", f"unsupported expected_dtype {target!r} for column {name!r}"
        )
    dtype = column.type
    expected = pa.type_for_alias(target)
    if expected == (dtype.value_type if _vector_type(dtype, pa) else dtype):
        return column
    if not allow_cast:
        raise AIWorkflowBoundaryError(
            "SL_AI_DTYPE_MISMATCH", f"column {name!r} has type {dtype}, expected {expected} (allow_cast=False)"
        )
    if _vector_type(dtype, pa):
        child = dtype.value_field.with_type(expected)
        if pa.types.is_fixed_size_list(dtype):
            expected = pa.list_(child, dtype.list_size)
        else:
            expected = pa.large_list(child) if pa.types.is_large_list(dtype) else pa.list_(child)
    try:
        return column.cast(expected)
    except (pa.ArrowException, ValueError, OverflowError) as error:
        raise AIWorkflowBoundaryError(
            "SL_AI_DTYPE_MISMATCH", f"cannot safely cast column {name!r} from {dtype} to {expected}"
        ) from error


def _apply_dtype_and_shape_checks(batch: Any, spec: TypedBatchSpec, pa: Any) -> Any:
    projected = _valid_rows(_project(batch, spec, pa), spec.null_policy, pa)
    if not spec.expected_dtypes and not spec.expected_shapes:
        return projected

    arrays: list[Any] = []
    fields: list[Any] = []
    for name in spec.selected_columns:
        col = projected.column(name)
        field = projected.schema.field(name)

        if name in spec.expected_dtypes:
            col = _typed_column(col, name, spec.expected_dtypes[name], spec.allow_cast, pa)
            field = field.with_type(col.type)

        if name in spec.expected_shapes:
            col = _require_shape(col, field, spec.expected_shapes[name], pa)
            field = field.with_type(col.type)

        arrays.append(col)
        fields.append(field)

    return pa.RecordBatch.from_arrays(arrays, schema=pa.schema(fields, metadata=projected.schema.metadata))


def _own_values(array: Any, pa: Any) -> Any:
    # Concatenating a logical slice gives fresh, offset-zero buffers for
    # ordinary leaves and vectors. Arrow can retain backing dictionaries and
    # out-of-line views on concatenation. Copy those owners explicitly.
    dtype = array.type
    if _vector_type(dtype, pa):
        dtype = dtype.value_type
    if (pa.types.is_primitive(dtype) or pa.types.is_string(dtype) or pa.types.is_large_string(dtype)
            or pa.types.is_binary(dtype) or pa.types.is_large_binary(dtype)
            or pa.types.is_fixed_size_binary(dtype) or pa.types.is_decimal(dtype)):
        return pa.concat_arrays([array])
    if not hasattr(array, "copy_to"):
        raise AIWorkflowBoundaryError(
            "SL_AI_INVALID_DTYPE", f"this Arrow build cannot detach writable buffers of type {array.type}"
        )
    return array.copy_to(pa.default_cpu_memory_manager())


def _make_model_ready_batch(batch_index: int, arrow_batch: Any, spec: TypedBatchSpec) -> ModelReadyBatch:
    if spec.writable:
        import pyarrow as pa

        arrow_batch = pa.RecordBatch.from_arrays(
            [_own_values(col, pa) for col in arrow_batch.columns], schema=arrow_batch.schema
        )
    features = {col: arrow_batch.column(col) for col in spec.feature_columns}
    labels = {col: arrow_batch.column(col) for col in spec.label_columns}
    ids = arrow_batch.column(spec.id_column) if spec.id_column is not None else None
    return ModelReadyBatch(
        batch_index=batch_index,
        num_rows=arrow_batch.num_rows,
        feature_columns=spec.feature_columns,
        label_columns=spec.label_columns,
        id_column=spec.id_column,
        features=features,
        labels=labels,
        ids=ids,
        record_batch=arrow_batch,
        device=spec.device,
        ownership="exclusive_copy" if spec.writable else "shared_read_only",
        writable=spec.writable,
        copied=spec.writable,
        python_rows_constructed=False,
    )


def _check_completion(envelope: Any, rows: int) -> None:
    if (envelope is None or envelope.status != "success"
            or envelope.fallback.attempted or envelope.fallback.allowed
            or envelope.field_bool("external_engine_invoked") is not False
            or envelope.field_int("output_row_count") != rows):
        raise AIWorkflowBoundaryError(
            "SL_AI_INVALID_SOURCE", "missing or inconsistent native batch completion report"
        )


def _table_batches(table: Any, pa: Any) -> Iterator[Any]:
    if table.num_rows:
        yield from table.to_batches()
    else:
        # Empty queries still have a schema and must satisfy the contract.
        yield pa.RecordBatch.from_pylist([], schema=table.schema)


def _input_batches(source: Any, pa: Any, batch_size: int | None, columns: tuple[str, ...]) -> Iterator[Any]:
    from .query import LazyFrame, Result

    if isinstance(source, LazyFrame):
        rows = 0
        received_schema = False
        # Keep projection in the ordinary plan. The planner retains any other
        # fields the original operators need, including filters and join keys.
        frame = source.select(*columns)
        with frame.iter_batches(batch_rows=min(batch_size or 2048, 2048), columnar=True) as producer:
            for result in producer:
                # Both transports restore native tensor metadata at this edge.
                table = result.to_arrow()
                received_schema = True
                rows += table.num_rows
                yield from _table_batches(table, pa)
            if not received_schema:
                raise AIWorkflowBoundaryError("SL_AI_INVALID_SOURCE", "native stream omitted its schema")
            _check_completion(getattr(producer.report, "envelope", None), rows)
    elif isinstance(source, Result):
        if source.operation != "collect":
            raise AIWorkflowBoundaryError("SL_AI_INVALID_SOURCE", "expected a collected result")
        table = source.to_arrow()
        _check_completion(source.envelope, table.num_rows)
        yield from _table_batches(table, pa)
    elif isinstance(source, pa.Table):
        yield from _table_batches(source, pa)
    elif isinstance(source, pa.RecordBatch):
        yield source
    elif hasattr(source, "__arrow_c_stream__"):
        with closing(pa.RecordBatchReader.from_stream(source)) as reader:
            seen = False
            for raw in reader:
                seen = True
                yield raw
            if not seen:
                yield pa.RecordBatch.from_pylist([], schema=reader.schema)
    else:
        raise AIWorkflowBoundaryError(
            "SL_AI_INVALID_SOURCE", "expected a ShardLoom LazyFrame, collected result or Arrow stream"
        )


def _validated_batches(
    source: Any, spec: TypedBatchSpec, pa: Any, batch_size: int | None = None,
) -> Iterator[Any]:
    with closing(_input_batches(source, pa, batch_size, spec.selected_columns)) as batches:
        for raw in batches:
            yield _apply_dtype_and_shape_checks(raw, spec, pa)


def _pieces(
    batches: Iterator[Any], size: int | None, pa: Any, drop_last: bool = False,
) -> Iterator[Any]:
    """Keep contiguous slices borrowed. Join only the slices for one outgoing batch."""
    pending = []
    rows = 0
    for batch in batches:
        if size is None:
            if batch.num_rows:
                yield batch
            continue
        offset = 0
        while offset < batch.num_rows:
            n = min(size - rows, batch.num_rows - offset)
            pending.append(batch.slice(offset, n))
            offset += n
            rows += n
            if rows == size:
                yield _join_pieces(pending, pa)
                pending.clear()
                rows = 0
    if pending and not drop_last:
        yield _join_pieces(pending, pa)


def _join_pieces(parts: list[Any], pa: Any) -> Any:
    if len(parts) == 1:
        return parts[0]
    combined = pa.Table.from_batches(parts).combine_chunks().to_batches()
    if len(combined) != 1:
        raise AIWorkflowBoundaryError("SL_AI_INVALID_BATCH_SIZE", "batch exceeds Arrow array capacity")
    return combined[0]


def _worker_rows(batches: Iterator[Any], worker_id: int, num_workers: int) -> Iterator[Any]:
    first = worker_id
    for batch in batches:
        if first < batch.num_rows:
            yield batch.take(list(range(first, batch.num_rows, num_workers)))
        first = (first - batch.num_rows) % num_workers


def _shuffle(batches: Iterator[Any], capacity: int, rng: Any, pa: Any) -> Iterator[Any]:
    # The buffer fills in logical rows, independent of input chunk boundaries.
    # Permute each buffer once, including the last partial buffer.
    for block in _pieces(batches, capacity, pa):
        order = list(range(block.num_rows))
        rng.shuffle(order)
        yield block.take(order)


def _delivery(
    source: Any, spec: TypedBatchSpec, batch_size: int | None, drop_last: bool,
    *, worker_id: int = 0, num_workers: int = 1, shuffle_buffer_size: int = 0, rng: Any = None,
) -> Iterator[ModelReadyBatch]:
    import pyarrow as pa

    with closing(_validated_batches(source, spec, pa, batch_size)) as inputs:
        rows = inputs if num_workers == 1 else _worker_rows(inputs, worker_id, num_workers)
        if shuffle_buffer_size:
            rows = _shuffle(rows, shuffle_buffer_size, rng, pa)
        for index, piece in enumerate(_pieces(rows, batch_size, pa, drop_last)):
            yield _make_model_ready_batch(index, piece, spec)


def _validate_batch_size(size: int) -> None:
    if type(size) is not int or size <= 0:
        raise AIWorkflowBoundaryError("SL_AI_INVALID_BATCH_SIZE", "batch_size must be a positive int")


def deliver_typed_batches(
    result_or_frame: Any,
    spec: TypedBatchSpec,
    *,
    batch_size: int | None = None,
    drop_last: bool = False,
) -> Iterator[ModelReadyBatch]:
    """Stream typed batches. Exhaustion verifies the final execution report.

    Close the iterator on early exit. Already delivered batches retain their
    buffers, but early exit does not certify completion of the whole query.
    """
    if batch_size is not None:
        _validate_batch_size(batch_size)
    yield from _delivery(result_or_frame, spec, batch_size, drop_last)
