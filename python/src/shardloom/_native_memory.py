# SPDX-License-Identifier: Apache-2.0
"""Explicit in-memory input adapters for the shared native session."""

from __future__ import annotations

from ._native_backend import _checked_native_call, _native_fields, native_resources


class NativeMemory:
    __slots__ = ()

    def from_arrow(self, producer, allocation):
        from ._native_batches import NativeResultBatch
        from .query import Result
        from .session import SessionSqlResult

        # Only our exact wrappers have a trusted retained-owner accessor. Do not
        # inspect arbitrary producer attributes before native resource admission.
        producer_type = type(producer)
        retained = (producer.native_result
                    if any(producer_type is candidate for candidate in (Result, NativeResultBatch, SessionSqlResult))
                    else None)
        return _checked_native_call(self.session.from_arrow,
            producer if retained is None else retained,
            resources=native_resources(self.module, allocation),
            timeout=self.timeout,
        )

    def selected_result(self, result, flags, allocation):
        """Retain exactly the classified positions under the same native grant."""
        return _checked_native_call(
            self.session._selected_result, result, flags,
            resources=native_resources(self.module, allocation), timeout=self.timeout,
        )

    def from_rows(self, rows, schema, allocation):
        from ._input_schema import normalize_schema

        fields = None if schema is None else _native_fields(normalize_schema(schema))
        return _checked_native_call(self.session.from_rows,
            rows, fields=fields, resources=native_resources(self.module, allocation),
            timeout=self.timeout,
        )

    def from_vortex_ipc(self, array_message, dtype_message, allocation):
        return _checked_native_call(self.session.from_vortex_ipc,
            array_message, dtype_message=dtype_message,
            resources=native_resources(self.module, allocation), timeout=self.timeout,
        )
