# SPDX-License-Identifier: Apache-2.0
"""Decode Arrow IPC at the input boundary. Native ingestion owns the snapshot."""

from __future__ import annotations

from contextlib import ExitStack
import os


def _open(source, pa, files):
    """Select the container before reading any batches."""
    if isinstance(source, (str, os.PathLike)):
        handle = files.enter_context(open(source, "rb"))
    elif isinstance(source, (bytes, bytearray, memoryview)):
        handle = pa.BufferReader(bytes(source))
    else:
        handle = source
    # Preserve a borrowed stream's current position. Never retry a later
    # decoding error as a file or replay a one-shot producer.
    try:
        start = handle.tell()
    except (AttributeError, OSError, ValueError):
        return pa.ipc.open_stream(handle)
    try:
        return pa.ipc.open_stream(handle)
    except (ValueError, OSError) as stream_error:
        try:
            handle.seek(start)
            return pa.ipc.open_file(handle)
        except (AttributeError, ValueError, OSError):
            raise stream_error from None


def _batches(reader):
    if hasattr(reader, "num_record_batches"):
        for index in range(reader.num_record_batches):
            yield reader.get_batch(index)
    else:
        yield from reader


def _check_fields(actual, expected):
    """Do not let an explicit schema hide a name or an unrecognized extension."""
    if sorted(actual.names) != sorted(expected.names):
        raise ValueError("Arrow input fields differ from the declared schema")

    def tagged(field):
        return (b"ARROW:extension:name" in (field.metadata or {})
                or hasattr(field.type, "extension_name")
                or any(tagged(field.type.field(i)) for i in range(field.type.num_fields)))

    for field in actual:
        if tagged(field) and not field.equals(expected.field(field.name), check_metadata=True):
            raise ValueError("Arrow input conversion cannot discard extension metadata")


def read_rows(source, pa, *, ipc=True, schema=None):
    """Decode a table or IPC input once, within the process row declaration limit."""
    from ._input_schema import MAX_PROCESS_ROWS, arrow_input_fields, normalize_schema
    from ._result_schema import _arrow_field, arrow_table_python_rows

    rows = []
    with ExitStack() as files:
        reader = _open(source, pa, files) if ipc else source
        if not ipc and not callable(getattr(reader, "to_pylist", None)):
            raise TypeError("expected an Arrow table")
        actual = getattr(reader, "schema", None)
        fields = ()
        if isinstance(actual, getattr(pa, "Schema", ())):
            declared = dict(normalize_schema(schema))
            if declared:
                expected = pa.schema([_arrow_field(name, dtype, pa) for name, dtype in declared.items()])
                _check_fields(actual, expected)
            fields = arrow_input_fields(actual, pa, declared)
            schema = declared or dict(fields)
        batches = _batches(reader) if ipc else (reader,)
        for batch in batches:
            if getattr(batch, "num_rows", 0) > MAX_PROCESS_ROWS - len(rows):
                raise ValueError("native row input exceeds 65,536 rows")
            rows.extend(arrow_table_python_rows(batch, fields, pa))
    return rows, schema


def _declared_batches(reader, schema, fields):
    # Preserve matching columns, including their backing buffers. Only changed
    # types enter the same checked conversion used by explicit batch input.
    from ._batches import MAX_INPUT_BATCH_ROWS, BatchInput
    from ._input_schema import wire_schema
    from pyarrow import RecordBatch

    names = schema.names
    changed = [i for i, field in enumerate(schema) if reader.schema.field(field.name).type != field.type]
    if changed:
        types = tuple(fields[i] for i in changed)
        converter = BatchInput((), wire_schema(types), types=types)
    for batch in reader:
        if batch.schema.names != names:
            batch = batch.select(names)
        for start in range(0, batch.num_rows, MAX_INPUT_BATCH_ROWS):
            part = batch.slice(start, MAX_INPUT_BATCH_ROWS)
            columns = part.columns
            if changed:
                converted = converter.arrow_batch(part.select(changed).to_pylist())
                for index, column in zip(changed, converted.columns):
                    columns[index] = column
            if any(not field.nullable and column.null_count for field, column in zip(schema, columns)):
                raise ValueError("Arrow IPC null in a nonnullable input field")
            yield RecordBatch.from_arrays(columns, schema=schema)


class IpcInput:
    """Supply decoded batches only after the native receiver admits its resources."""

    def __init__(self, source, pa, files, schema):
        self._source = source
        self._pa = pa
        self._files = files
        self._schema = schema

    def __arrow_c_stream__(self, requested_schema=None):
        from ._input_schema import normalize_schema
        from ._result_schema import _arrow_field

        pa = self._pa
        fields = normalize_schema(self._schema)
        reader = _open(self._source, pa, self._files)
        if not hasattr(reader, "__arrow_c_stream__"):
            reader = pa.RecordBatchReader.from_batches(reader.schema, _batches(reader))
        if fields:
            schema = pa.schema([_arrow_field(name, dtype, pa) for name, dtype in fields])
            _check_fields(reader.schema, schema)
            if not reader.schema.equals(schema, check_metadata=True):
                reader = pa.RecordBatchReader.from_batches(schema, _declared_batches(reader, schema, fields))
        return reader.__arrow_c_stream__(requested_schema)
