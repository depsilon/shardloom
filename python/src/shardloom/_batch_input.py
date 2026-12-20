# SPDX-License-Identifier: Apache-2.0
"""Inert bounded producers shared by native, Arrow IPC and CLI input adapters."""

from __future__ import annotations

from typing import Any, Mapping, Sequence

from ._result_schema import ResultType

MAX_INPUT_BATCH_ROWS = 2048
_MAX_INPUT_FRAME = 8 << 20


def validate_inputs(bindings, inputs):
    expected = {}
    for uri, binding in (bindings or {}).items():
        if "memory_input" in binding:
            memory = binding["memory_input"]
            if not isinstance(memory, Mapping):
                raise ValueError("memory_input must be a typed declaration")
            if memory.get("kind") == "batches":
                expected[uri] = memory
    if set(expected) != set(inputs or {}):
        raise ValueError("batch inputs must match the complete set of batch source declarations")
    for uri, source in (inputs or {}).items():
        if not isinstance(source, BatchInput) or tuple(map(tuple, expected[uri].get("schema", ()))) != source.schema:
            raise ValueError("batch input schema differs from its source declaration")


class BatchInput:
    """Inert input declaration. A factory supplies a fresh iterable for each call."""

    def __init__(self, batches: object, schema: tuple[tuple[str, object], ...], *,
                 types: tuple[tuple[str, ResultType], ...] | None = None):
        from ._input_schema import normalize_schema

        if not callable(batches) and not hasattr(batches, "__iter__"):
            raise TypeError("batches must be an iterable or a factory returning an iterable")
        self.schema = schema
        self._types = types if types is not None else normalize_schema(dict(schema))
        self._batches = batches
        self._used = False

    def open(self):
        if callable(self._batches):
            return iter(self._batches())
        if self._used:
            raise ValueError("batch input has already been consumed; use a batch factory for repeated execution")
        self._used = True
        return iter(self._batches)

    def __call__(self):
        """Keep one producer identity across immutable native declarations."""
        return self.open()

    def encode(self, batch: object) -> list[list[str | None]]:
        from ._input_schema import encode_cell

        if isinstance(batch, (str, bytes, bytearray)) or not isinstance(batch, Sequence):
            raise TypeError("each input batch must be a sequence of row mappings")
        if len(batch) > MAX_INPUT_BATCH_ROWS:
            raise ValueError("each input batch must contain at most 2,048 rows")
        names = {name for name, _ in self.schema}
        rows = []
        # Bound encoded values before JSON serialization as well as bounding the
        # final frame. The caller's original objects remain caller-owned.
        value_bytes = 0
        for row in batch:
            if not isinstance(row, Mapping) or set(row) != names:
                raise ValueError("batch rows must match the complete declared schema")
            values = []
            for name, dtype in self._types:
                value = encode_cell(dtype, row[name])
                if value is not None and len(value) > _MAX_INPUT_FRAME:
                    raise ValueError("input batch value exceeds 8 MiB")
                value_bytes += 1 if value is None else len(value.encode("utf-8"))
                if value_bytes > _MAX_INPUT_FRAME:
                    raise ValueError("input batch values exceed 8 MiB")
                values.append(value)
            rows.append(values)
        return rows

    @staticmethod
    def _arrow_input_value(value: Any, dtype: ResultType) -> Any:
        from ._input_schema import temporal_input_value
        from ._temporal import temporal_parts

        if value is None:
            return None
        if temporal_parts(dtype.name) is not None:
            return temporal_input_value(dtype.name, value)
        if dtype.name in {"list", "fixed_size_list", "embedding", "fixed_shape_tensor"}:
            child = dtype.parameters[0]
            return [BatchInput._arrow_input_value(item, child) for item in value]
        if dtype.name in {
            "variable_shape_tensor",
            "sparse_vector",
            "quantized_vector",
            "point",
            "linestring",
            "polygon",
        }:
            return BatchInput._arrow_input_value(value, dtype.parameters[0])
        if dtype.name == "struct":
            return {
                field_name: BatchInput._arrow_input_value(value[field_name], child)
                for field_name, child in dtype.parameters
            }
        return value

    def arrow_batch(self, batch: object):
        """Admit one bounded batch against the declared input types."""
        import pyarrow

        from ._result_schema import _arrow_field, _contains_uuid, arrow_table

        expected_names = tuple(name for name, _ in self.schema)
        pa_schema = pyarrow.schema([_arrow_field(name, dtype, pyarrow) for name, dtype in self._types])
        if isinstance(batch, pyarrow.RecordBatch):
            if batch.num_rows > MAX_INPUT_BATCH_ROWS or tuple(batch.schema.names) != expected_names:
                raise ValueError("input RecordBatch schema or row count differs from declaration")
            for idx, expected_field in enumerate(pa_schema):
                actual_field = batch.schema.field(idx)
                if actual_field.type != expected_field.type or (
                    not expected_field.nullable and batch.column(idx).null_count > 0
                ):
                    raise ValueError("input RecordBatch schema or row count differs from declaration")
            record_batch = (
                pyarrow.RecordBatch.from_arrays(batch.columns, schema=pa_schema)
                if batch.schema != pa_schema
                else batch
            )
        elif isinstance(batch, pyarrow.Table):
            if batch.num_rows > MAX_INPUT_BATCH_ROWS or tuple(batch.schema.names) != expected_names:
                raise ValueError("input Table schema or row count differs from declaration")
            for idx, expected_field in enumerate(pa_schema):
                actual_field = batch.schema.field(idx)
                if actual_field.type != expected_field.type or (
                    not expected_field.nullable and batch.column(idx).null_count > 0
                ):
                    raise ValueError("input Table schema or row count differs from declaration")
            combined = batch.combine_chunks()
            batches = combined.to_batches()
            if not batches:
                record_batch = pyarrow.RecordBatch.from_pylist([], schema=pa_schema)
            elif len(batches) == 1:
                raw_batch = batches[0]
                record_batch = (
                    pyarrow.RecordBatch.from_arrays(raw_batch.columns, schema=pa_schema)
                    if raw_batch.schema != pa_schema
                    else raw_batch
                )
            else:
                raise ValueError("input Table exceeds single RecordBatch framing")
        elif isinstance(batch, Sequence) and not isinstance(batch, (str, bytes, bytearray)):
            self.encode(batch)
            normalized_rows = [
                {name: BatchInput._arrow_input_value(row[name], dtype) for name, dtype in self._types}
                for row in batch
            ]
            if any(_contains_uuid(dtype) for _, dtype in self._types):
                table = arrow_table(normalized_rows, self._types, pyarrow)
                batches = table.combine_chunks().to_batches()
                record_batch = batches[0] if batches else pyarrow.RecordBatch.from_pylist([], schema=table.schema)
            else:
                record_batch = pyarrow.RecordBatch.from_pylist(normalized_rows, schema=pa_schema)
        else:
            raise TypeError("each input batch must be a RecordBatch, Table, or sequence of row mappings")

        return record_batch

    def encode_arrow_ipc(self, batch: object) -> bytes:
        import pyarrow

        record_batch = self.arrow_batch(batch)
        sink = pyarrow.BufferOutputStream()
        with pyarrow.ipc.new_stream(sink, record_batch.schema) as writer:
            writer.write_batch(record_batch)
        payload = bytes(sink.getvalue())
        if not 0 < len(payload) <= _MAX_INPUT_FRAME:
            raise ValueError("Arrow IPC input batch exceeds 8 MiB frame bound")
        return payload
