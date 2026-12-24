# SPDX-License-Identifier: Apache-2.0
"""Optional conversions of a completed result for external consumers."""

from __future__ import annotations

import sys

from .query import Result


def _result_to_pandas(report: Result, pandas: object) -> object:
    # Object columns preserve NULL and full-width integers without float coercion.
    return getattr(pandas, "DataFrame")(report.python_objects, columns=report.result_columns, dtype=object)


def _result_to_arrow_table(report: Result, pyarrow: object) -> object:
    native = getattr(report, "native_result", None)
    if native is None:
        from ._result_values import arrow_table
        return arrow_table(report.result_rows, report.result_schema, pyarrow)

    table = pyarrow.RecordBatchReader.from_stream(native).read_all()
    # Only the native producer validates its Vortex schema before export.
    # Both tensor layouts require children (or an Arrow extension wrapper).
    # For plain leaves the stream already has the final types, even if empty.
    module = sys.modules.get("shardloom._native")
    if module is not None and (type(native) is getattr(module, "Result", None)
                               or type(native) is getattr(module, "ColumnarBatch", None)):
        if all(field.type.num_fields == 0 and not isinstance(field.type, pyarrow.BaseExtensionType)
               and not field.metadata for field in table.schema):
            return table
    from ._tensor import restore_arrow_schema
    return restore_arrow_schema(table, report.result_schema, pyarrow)


def _result_to_arrow_ipc(report: Result, pyarrow: object) -> bytes:
    table = _result_to_arrow_table(report, pyarrow)
    sink = getattr(pyarrow, "BufferOutputStream")()
    with pyarrow.ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return sink.getvalue().to_pybytes()


def _result_to_numpy(report: Result, numpy: object) -> object:
    rows, columns = report.python_objects, report.result_columns
    # Assign whole cells to keep mixed scalars and nested values in two axes.
    values = getattr(numpy, "empty")((len(rows), len(columns)), dtype=object)
    for index, row in enumerate(rows):
        for column_index, column in enumerate(columns):
            values[index, column_index] = row[column]
    return values
