# SPDX-License-Identifier: Apache-2.0
"""Optional conversions of a completed result for external consumers."""

from __future__ import annotations

from ._result_schema import arrow_table
from .query import Result


def _result_to_pandas(report: Result, pandas: object) -> object:
    # Object columns preserve NULL and full-width integers without float coercion.
    return getattr(pandas, "DataFrame")(report.python_objects, columns=report.result_columns, dtype=object)


def _result_to_arrow_table(report: Result, pyarrow: object) -> object:
    if getattr(report, "native_result", None) is not None:
        from ._tensor import restore_arrow_schema
        table = pyarrow.RecordBatchReader.from_stream(report.native_result).read_all()
        return restore_arrow_schema(table, report.result_schema, pyarrow)
    return arrow_table(report.result_rows, report.result_schema, pyarrow)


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
