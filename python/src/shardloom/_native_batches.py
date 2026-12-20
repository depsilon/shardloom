# SPDX-License-Identifier: Apache-2.0
"""Native batches retain their producer and result owners until closed."""

from __future__ import annotations

import threading
import time

from . import _native_backend as _backend
from ._extension_ids import SPATIAL_KINDS, VECTOR_KINDS


def _batch_schema(fields):
    from ._result_schema import ResultType

    def dtype(value):
        name = value["type"]
        if name in SPATIAL_KINDS:
            from . import _spatial
            storage = dtype(value["storage"])
            metadata = _spatial.decode_metadata(value["metadata"])
            _spatial.validate_storage(name, storage)
            if storage.nullable != value["nullable"]:
                raise ValueError("spatial storage nullability differs from geometry")
            parameters = (storage, metadata)
        elif name == "decimal128":
            parameters = (value["precision"], value["scale"])
        elif name in {"list", "fixed_size_list", "embedding", "fixed_shape_tensor"}:
            parameters = (dtype(value["item"]),)
            if name != "list":
                parameters += (value["size"],)
            if name == "embedding":
                from ._embedding import decode_metadata
                parameters += (decode_metadata(value["metadata"]),)
            elif name == "fixed_shape_tensor":
                from ._tensor import decode_metadata
                parameters += (decode_metadata(value["metadata"]),)
        elif name in VECTOR_KINDS:
            from . import _vector
            storage = ResultType("struct", value["nullable"], tuple(
                (field_name, dtype(field)) for field_name, field in value["fields"]))
            if not isinstance(value["metadata"], str):
                raise ValueError("native vector metadata must be canonical JSON text")
            metadata = _vector.decode_metadata(name, value["metadata"])
            if _vector.metadata_json(metadata) != value["metadata"]:
                raise ValueError("native vector metadata requires its canonical encoding")
            _vector.storage_fields(name, storage, metadata)
            parameters = (storage, metadata)
        elif name == "variable_shape_tensor":
            from . import _variable_tensor
            storage = ResultType("struct", value["nullable"], tuple(
                (field_name, dtype(field)) for field_name, field in value["fields"]))
            rank = _variable_tensor.storage_rank(storage)
            if not isinstance(value["metadata"], str):
                raise ValueError("native variable tensor metadata must be canonical JSON text")
            metadata = _variable_tensor.decode_metadata(value["metadata"], rank)
            if _variable_tensor.metadata_json(metadata) != value["metadata"]:
                raise ValueError("native variable tensor metadata requires its canonical encoding")
            parameters = (storage, metadata)
        elif name == "struct":
            parameters = tuple((name, dtype(field)) for name, field in value["fields"])
        else:
            parameters = ()
        return ResultType(name, value["nullable"], parameters)

    return tuple((name, dtype(field)) for name, field in fields)


class NativeResultBatch:
    def __init__(self, batch, index):
        self.native_result = batch
        self.index = index

    @property
    def schema(self):
        return self.result_schema

    def to_rows(self):
        """Explicitly convert this provisional native batch to Python values."""
        return self.python_objects

    @property
    def result_schema(self):
        return _batch_schema(self.native_result.schema)

    @property
    def result_columns(self):
        return tuple(name for name, _ in self.result_schema)

    @property
    def result_rows(self):
        return tuple(self.native_result.row_export(wire_values=True))

    @property
    def python_objects(self):
        return tuple(self.native_result.row_export())

    def to_arrow(self):
        import pyarrow
        from ._tensor import restore_arrow_schema
        table = pyarrow.RecordBatchReader.from_stream(self.native_result).read_all()
        return restore_arrow_schema(table, self.result_schema, pyarrow)

    def to_pandas(self):
        from ._result_exports import _result_to_pandas
        import pandas
        return _result_to_pandas(self, pandas)

    def to_numpy(self):
        from ._result_exports import _result_to_numpy
        import numpy
        return _result_to_numpy(self, numpy)

    def __arrow_c_stream__(self, requested_schema=None):
        return self.native_result.__arrow_c_stream__(requested_schema)


class NativeBatchIterator:
    def __init__(self, backend, request, allocation, batch_rows):
        self._backend = backend
        self._request = request
        self._allocation = allocation
        self._batch_rows = batch_rows
        self._stream = None
        self._pending = None
        self._offset = 0
        self._index = 0
        self._closed = False
        self._deadline = None
        self._client = None
        self._cancelled = threading.Event()
        self._iteration_lock = threading.RLock()
        self._pulling = False
        self.report = None

    def __iter__(self):
        return self

    def __next__(self):
        with self._iteration_lock:
            self._pulling = True
            try:
                return self._next_batch()
            finally:
                self._pulling = False

    def _raise_if_cancelled(self):
        # Cancellation is a failed execution, including when it closed a paused
        # iterator. Report it once before the ordinary closed-stream sentinel.
        if self._cancelled.is_set():
            self._cancelled.clear()
            from .errors import _cancelled_error
            raise _cancelled_error(("run",), forced=False)

    def _next_batch(self):
        if self._closed and not self._cancelled.is_set():
            raise StopIteration
        try:
            self._raise_if_cancelled()
            if self._client is not None:
                self._client._ensure_open()
            if self._stream is None:
                if self._backend.timeout is not None:
                    self._deadline = time.monotonic() + self._backend.timeout
                resources = _backend.native_resources(self._backend.module, self._allocation)
                plan = self._backend._plan(self._request, self._allocation, resources=resources)
                stream_options = dict(
                    resources=resources,
                    timeout=_backend._remaining(self._deadline),
                )
                output_window_bytes = self._request.get("output_window_bytes", 0)
                if output_window_bytes:
                    stream_options["output_window_bytes"] = output_window_bytes
                self._stream = plan.iter_batches(**stream_options)
            if self._deadline is not None and time.monotonic() >= self._deadline:
                from .errors import ShardLoomTimeoutError
                raise ShardLoomTimeoutError(
                    ("shardloom._native", "run"), self._backend.timeout,
                    message="native execution deadline exceeded; no fallback execution was attempted",
                )
            if self._pending is None:
                try:
                    self._pending = next(self._stream)
                except StopIteration:
                    self._raise_if_cancelled()
                    from .client import PublicWorkflowExecution
                    fields = self._stream.report
                    if fields is None:
                        raise RuntimeError("native stream omitted its completed execution report")
                    self.report = PublicWorkflowExecution(_backend.execution_envelope(fields))
                    self.close()
                    raise
                self._offset = 0
            self._raise_if_cancelled()
            length = min(self._batch_rows, self._pending.row_count - self._offset)
            batch = self._pending.slice(self._offset, length)
            self._offset += length
            if self._offset == self._pending.row_count:
                self._pending = None
            result = NativeResultBatch(batch, self._index)
            self._index += 1
            return result
        except BaseException as error:
            try:
                self.close()
            except BaseException:
                # Preserve the original producer/native failure after draining.
                pass
            if getattr(error, "diagnostic", None) is not None:
                _backend._failure(error, check=True)
            raise

    def close(self):
        with self._iteration_lock:
            if not self._closed:
                self._closed = True
                self._pending = None
                try:
                    if self._stream is not None:
                        self._stream.close()
                finally:
                    if self._client is not None:
                        with self._client._native_backend_lock:
                            self._client._batch_streams.discard(self)

    def cancel(self):
        """Cancel demand without blocking a running producer callback."""
        if self._closed:
            return
        self._cancelled.set()
        if self._pulling:
            return
        if self._iteration_lock.acquire(blocking=False):
            try:
                self.close()
            finally:
                self._iteration_lock.release()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def __del__(self):
        self.close()
