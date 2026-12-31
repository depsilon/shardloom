# SPDX-License-Identifier: Apache-2.0
"""Incremental delivery declarations shared by frames, clients and native sessions."""

from __future__ import annotations

from typing import Mapping

from ._native_backend import validate_output_window_bytes
from .execution_resources import ExecutionResources, local_resources


class FrameBatches:
    __slots__ = ()

    def iter_batches(
        self, *, batch_rows: int = 2048, columnar: bool = False,
        memory_gb: int | None = None,
        memory_bytes: int | None = None,
        resources: ExecutionResources | None = None,
        max_parallelism: int | None = None,
        spill: Mapping[str, object] | str | None = None,
        output_window_bytes: int = 0,
    ):
        """Consume native batches incrementally; use a with block for early close.

        Set ``columnar=True`` to use Arrow IPC for a subprocess and leave
        native batches in their existing columnar owner. This requires
        PyArrow and an IPC-enabled CLI for subprocess execution.

        Opt into native two-batch delivery with ``output_window_bytes=4194304``.
        Eligible plans include immutable memory scans and direct fixed-width
        projections from one held file with a verified row count. Zero and
        ineligible plans keep ordinary demand.

        The final iterator report establishes completion. Retained native batch
        buffers remain charged to the original grant until their last owner is
        released; separate Python and consumer allocations use caller memory.
        Supported local files use the shared direct readers for batch consumption.
        """
        from .query import _terminal_resource_kwargs

        inputs = self._action_inputs()
        if inputs is None:
            raise ValueError("batch consumption requires an admitted native SQL declaration")
        return self.client.public_workflow_batches(
            self._surface, batch_rows=batch_rows, columnar=columnar, **inputs,
            output_window_bytes=output_window_bytes,
            evidence_level="production_admitted_local_workflow",
            **_terminal_resource_kwargs(memory_gb, max_parallelism, spill, inherited=self.resources, limits=self.resource_limits, memory_bytes=memory_bytes, resources=resources),
        )


class NativeBatches:
    __slots__ = ()

    def batches(self, request, allocation, batch_rows):
        output_window_bytes = validate_output_window_bytes(request.get("output_window_bytes", 0))
        if "output_window_bytes" in request:
            request = dict(request, output_window_bytes=output_window_bytes)
        if type(batch_rows) is not int or batch_rows <= 0:
            raise ValueError("batch_rows must be a positive integer")
        if request.get("requested_output", "collect") != "collect":
            raise ValueError("incremental result consumption requires collect output")
        # Retain an inert declaration until first demand; validation above does
        # not advance a producer or start native execution.
        from ._native_batches import NativeBatchIterator

        return NativeBatchIterator(self, request, allocation, batch_rows)


def workflow_batches(client, surface, batch_rows, input_batches, output_window_bytes, kwargs):
    output_window_bytes = validate_output_window_bytes(output_window_bytes)
    columnar = kwargs.pop("columnar", False)
    if type(columnar) is not bool:
        raise ValueError("columnar must be a boolean")
    if client.transport == "native":
        request = dict(kwargs, surface=surface, input_batches=input_batches)
        if output_window_bytes:
            request["output_window_bytes"] = output_window_bytes
        allocation = local_resources(
            memory_gb=kwargs.get("memory_gb"), memory_bytes=kwargs.get("memory_bytes"),
            max_parallelism=kwargs.get("max_parallelism"), resources=kwargs.get("resources"),
            inherited=client.resources, limits=client.resource_limits,
        )
        iterator = client._native_backend_for().batches(request, allocation, batch_rows)
        with client._native_backend_lock:
            client._ensure_open()
            iterator._client = client
            client._batch_streams.add(iterator)
        return iterator
    if output_window_bytes:
        raise ValueError("output_window_bytes requires transport='native'")
    kwargs.pop("_native_plan", None)
    kwargs.pop("_native_frame", None)
    from ._batches import ResultBatchIterator, validate_inputs
    if kwargs.get("requested_output", "collect") != "collect":
        raise ValueError("incremental result consumption requires collect output")
    kwargs.setdefault("bounded", True)
    args = client._public_workflow_facade_args("run", surface, **kwargs)
    validate_inputs(kwargs.get("source_bindings"), input_batches)
    return ResultBatchIterator(
        client, args, inputs=input_batches, batch_rows=batch_rows,
        wire_format="arrow_ipc" if columnar else "json",
    )
