"""Optional in-process transport over the shared ShardLoom native runtime.

Importing this adapter does not load the extension, allocate a runtime, inspect
data or resolve a binary. Native values stay outside report serialization.
"""

from __future__ import annotations

import importlib
import json
import math
import os
import sys
import threading
import time
import weakref
from collections.abc import Mapping
from typing import TYPE_CHECKING as _TYPE_CHECKING

from ._exports import DeferredMethod as _DeferredMethod, deferred_exports as _deferred_exports
from .execution_resources import ExecutionResources, ShardLoomResourceConfigurationError, _LocalRequest
from .models import OutputEnvelope

_OUTPUT_WINDOW_BYTES = 4_194_304


def validate_output_window_bytes(value: object) -> int:
    """Validate the explicit native output-window request without loading native code."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError("output_window_bytes must be an integer (0 or 4194304)")
    # Preserve the actual integer payload without invoking subclass conversion,
    # equality or truth-value hooks before native admission.
    value = int.__int__(value)
    if value not in (0, _OUTPUT_WINDOW_BYTES):
        raise ValueError("output_window_bytes must be 0 or 4194304")
    return value


def normalize_transport(value: object) -> str:
    if value not in ("subprocess", "native"):
        raise ValueError("transport must be 'subprocess' or 'native'")
    return value


def normalize_float_policy(value: object) -> str:
    """Validate the immutable floating semantics selector."""
    if not isinstance(value, str) or value not in ("strict", "extended"):
        raise ValueError("float_policy must be 'strict' or 'extended'")
    return value


def normalize_recursion_limit(value: object) -> int:
    """Validate the immutable recursive-term evaluation bound."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError("recursion_limit must be an integer from 1 through 2**64-1")
    value = int.__int__(value)
    if value < 1 or value > (1 << 64) - 1:
        raise ValueError("recursion_limit must be an integer from 1 through 2**64-1")
    return value


def application_transport(transport=None, *, binary=None, repo_root=None, env=None):
    """Choose once from installation configuration, never from execution success.

    Native Linux/macOS packages are the ordinary path. Windows and explicitly
    configured CLI/source installations use process isolation. This function
    does not load the extension, inspect datasets, or select any resources.
    """
    if transport is not None:
        return normalize_transport(transport)
    environment = dict(os.environ)
    if env is not None:
        environment.update(env)
    if (binary is not None or repo_root is not None
            or environment.get("SHARDLOOM_BIN") or environment.get("SHARDLOOM_REPO_ROOT")):
        return "subprocess"
    if sys.platform in {"linux", "darwin"}:
        return "native"
    if sys.platform == "win32":
        return "subprocess"
    from .errors import ShardLoomInstallationError
    raise ShardLoomInstallationError(
        f"No default ShardLoom installation contract exists for platform {sys.platform!r}. "
        "Select an explicitly supported native build or CLI installation."
    )


def validate_timeout(value):
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError("timeout must be a finite nonnegative number of seconds")
    try:
        seconds = float(value)
    except OverflowError as error:
        raise ValueError("timeout must be a finite nonnegative number of seconds") from error
    if not math.isfinite(seconds) or seconds < 0:
        raise ValueError("timeout must be a finite nonnegative number of seconds")
    return seconds


def _remaining(deadline):
    return None if deadline is None else max(0.0, deadline - time.monotonic())


def load_native():
    try:
        return importlib.import_module("shardloom._native")
    except ImportError as error:
        from .errors import ShardLoomInstallationError
        raise ShardLoomInstallationError(
            "transport='native' requires the optional shardloom._native extension; "
            "install a package containing that extension or explicitly select "
            "transport='subprocess'. No alternate transport was started."
        ) from error


def native_resources(module, allocation: ExecutionResources | _LocalRequest):
    limits = allocation.limits
    if isinstance(allocation, _LocalRequest):
        try:
            return module.ExecutionResources._local(
                allocation.memory_bytes, allocation.max_parallelism,
                origin=(allocation.memory_origin if allocation.memory_bytes is not None
                        else allocation.parallelism_origin),
                memory_limit_bytes=None if limits is None else limits.memory_bytes,
                parallelism_limit=None if limits is None else limits.max_parallelism,
            )
        except ValueError as exc:
            raise ShardLoomResourceConfigurationError(str(exc)) from exc
    return module.ExecutionResources(
        allocation.memory_bytes, allocation.max_parallelism,
        memory_origin=allocation.memory_origin,
        parallelism_origin=allocation.parallelism_origin,
        memory_limit_bytes=None if limits is None else limits.memory_bytes,
        parallelism_limit=None if limits is None else limits.max_parallelism,
    )


def _native_fields(fields):
    from ._input_schema import _wire_type
    import json

    return [(name, json.dumps(_wire_type(dtype), ensure_ascii=False, separators=(",", ":")))
            for name, dtype in fields]


def _spill_argument(spill):
    return json.dumps(dict(spill), sort_keys=True) if isinstance(spill, Mapping) else spill


class NativePlanState:
    """One declaration per immutable owner. All access holds the state lock."""

    __slots__ = ("lock", "registry", "key", "plan", "spill", "__weakref__")

    def __init__(self):
        self.lock = threading.Lock()
        self.registry = self.key = self.plan = self.spill = None

    def lookup(self, backend, key, spill, inspect_only=False):
        if self.registry is not backend._plans or self.plan is None or self.key != key:
            return None
        if self.spill == spill:
            return self.plan
        # Spill policy belongs to execution. Keep one active binding per
        # owner and never evict a prepared action just to inspect a graph.
        plan = _checked_native_call(self.plan.with_spill, spill)
        if not inspect_only:
            self.plan, self.spill = plan, spill
        return plan

    def publish(self, backend, key, plan, spill):
        # A registry holds weak references only. Its identity outlives a
        # recycled backend address without keeping the client itself alive.
        if self.registry is not backend._plans:
            with backend._plans_lock:
                backend._plans.add(self)
            self.registry = backend._plans
        self.key, self.plan, self.spill = key, plan, spill


def execution_envelope(fields, *, result=None, operation="collect"):
    fields = dict(fields)
    fields["python_execution_transport"] = "native"
    fields["python_result_ownership"] = "retained_native" if result is not None else "native_operation_report"
    envelope = OutputEnvelope.from_field_mapping(
        fields, command="run", summary=f"native {operation} completed",
        human_text=f"native {operation} completed",
    )
    object.__setattr__(envelope, "_native_result", result)
    return envelope


def _failure(error, *, check):
    from .errors import ShardLoomCommandError

    if getattr(error, "_shardloom_application_callback_error", False) is True:
        raise error
    diagnostic = getattr(error, "diagnostic", None)
    if diagnostic is None:
        raise error
    fields = dict(getattr(error, "resource_fields", {}))
    fields["python_execution_transport"] = "native"
    envelope = OutputEnvelope.from_field_mapping(
        fields, command="run", status="error",
        summary=str(error), human_text=str(error),
    )
    raw = dict(envelope.raw)
    raw["diagnostics"] = [diagnostic]
    envelope = OutputEnvelope.from_json(raw)
    if check:
        raise ShardLoomCommandError(("shardloom._native", "run"), 2, envelope, "") from error
    return envelope


def _checked_native_call(function, *args, **kwargs):
    try:
        return function(*args, **kwargs)
    except Exception as error:
        return _failure(error, check=True)


if _TYPE_CHECKING:
    from ._batch_declarations import NativeBatches as _NativeBatches
    from ._native_inspection import NativeInspection as _NativeInspection
    from ._native_memory import NativeMemory as _NativeMemory

    class _NativeMethods(_NativeBatches, _NativeInspection, _NativeMemory):
        pass
else:
    class _NativeMethods:
        __slots__ = ()

        _DeferredMethod.install(locals(), "_batch_declarations", "NativeBatches", ("batches",))
        _DeferredMethod.install(locals(), "_native_inspection", "NativeInspection", (
            "explain", "schema", "route",
        ))
        _DeferredMethod.install(locals(), "_native_memory", "NativeMemory", (
            "from_arrow", "from_rows", "from_vortex_ipc", "selected_result",
        ))


class NativeBackend(_NativeMethods):
    def __init__(self, allocation: ExecutionResources | _LocalRequest | None, limits, timeout=None, *, float_policy="strict", recursion_limit=1000):
        float_policy = normalize_float_policy(float_policy)
        recursion_limit = normalize_recursion_limit(recursion_limit)
        self.module = load_native()
        self.timeout = validate_timeout(timeout)
        self._plans = weakref.WeakSet()
        self._plans_lock = threading.Lock()
        # A shared client's administrator policy persists. Per-context/per-call
        # ceilings accompany every operation but cannot change the client policy.
        self.session = self.module.Session(
            native_resources(self.module, allocation) if isinstance(allocation, ExecutionResources) else None,
            memory_limit_bytes=None if limits is None else limits.memory_bytes,
            parallelism_limit=None if limits is None else limits.max_parallelism,
            float_policy=float_policy,
            recursion_limit=recursion_limit,
        )

    def command(self, args):
        return _checked_native_call(self.session.command, args, timeout=self.timeout)

    def declaration(self, frame, spill=None, *, inspect_only=False):
        from ._connected import native_declaration
        return native_declaration(self, frame, _spill_argument(spill), inspect_only=inspect_only)

    def close(self):
        self.session.close()

    def cancel(self):
        self.session.cancel()

    def release_prepared(self):
        """Release native plan preparation without closing source/result owners."""
        with self._plans_lock:
            states = list(self._plans)
        for state in states:
            with state.lock:
                # The same immutable source may have been rebound by a
                # different client since this registry saw it.
                if state.registry is self._plans and state.plan is not None:
                    _checked_native_call(state.plan.release_prepared)
                    state.key, state.plan, state.spill = None, None, None

    def _plan(self, request, allocation, *, resources=None, inspect_only=False):
        if request.get("fanout_outputs") and request.get("requested_output", "collect") == "collect":
            raise ValueError("native fanout requires an explicit primary output")
        operation_options = any(
            name.startswith(("native_vortex_", "vortex_"))
            and value is not None and value is not False
            for name, value in request.items()
        )
        if request.get("_native_frame") is not None:
            frame = request["_native_frame"]
            if operation_options:
                raise ValueError("operation-specific overrides cannot replace the relation")
            plan = self.declaration(frame, request.get("spill"), inspect_only=inspect_only)
            target = request.get("output_ref")
            fields = plan.check_action(
                request.get("surface", frame._surface), request.get("requested_output", "collect"),
                target=None if target is None else os.fsdecode(target),
                execution_policy=request.get("execution_policy", "vortex_middle"),
                materialization_policy=request.get("materialization_policy", "bounded"),
                evidence_level=request.get("evidence_level", "runtime_smoke"),
                bounded=request.get("bounded") is not False,
                resources=resources,
                inspect=inspect_only,
            )
            return fields if inspect_only else plan
        from ._native_request import bind_request

        return bind_request(self, request, allocation, operation_options)

    def execute(self, request, allocation, *, check):
        from .client import PublicWorkflowExecution

        deadline = None if self.timeout is None else time.monotonic() + self.timeout
        try:
            resources = native_resources(self.module, allocation)
            output = request.get("requested_output", "collect").strip().lower().replace("-", "_")
            plan = self._plan(dict(request, requested_output=output), allocation, resources=resources)
            if output == "collect":
                result = plan.collect(resources=resources, timeout=_remaining(deadline))
                envelope = execution_envelope(result.report, result=result)
            else:
                path = request.get("output_ref")
                if path is None:
                    raise ValueError("native output requires output_ref")
                fanout = request.get("fanout_outputs")
                if fanout is not None:
                    from ._write_options import _iter_fanout_outputs

                    fanout = _iter_fanout_outputs(fanout)
                options = dict(overwrite=request.get("allow_overwrite", False),
                               resources=resources, timeout=_remaining(deadline))
                if fanout:
                    from ._write_options import _public_write_request_for_format
                    targets = [(path, output)] + [
                        (target, _public_write_request_for_format(format_name))
                        for format_name, target in fanout
                    ]
                    fields = plan.write_many(targets, **options)
                else:
                    fields = plan.write(path, output, **options)
                envelope = execution_envelope(fields, operation=output)
        except Exception as error:
            envelope = _failure(error, check=check)
        return PublicWorkflowExecution(envelope)


if _TYPE_CHECKING:
    from ._native_batches import (
        NativeBatchIterator as NativeBatchIterator,
        NativeResultBatch as NativeResultBatch,
        _batch_schema as _batch_schema,
    )

__getattr__, __dir__, __all__ = _deferred_exports(
    globals(),
    {"_range_declaration": "_native_inputs", **dict.fromkeys(
        ("NativeBatchIterator", "NativeResultBatch", "_batch_schema"), "_native_batches",
    )},
)
