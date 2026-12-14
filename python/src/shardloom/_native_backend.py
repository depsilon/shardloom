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

from .execution_resources import ExecutionResources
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


def native_resources(module, allocation: ExecutionResources):
    limits = allocation.limits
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


def _range_declaration(reference, memory):
    """Keep endpoints intact until the shared Rust declaration checks the range."""
    if set(memory) - {"kind", "column", "start", "end", "step", "inclusive"}:
        raise ValueError("unexpected field in range declaration")
    inclusive = memory.get("inclusive", False)
    if not isinstance(inclusive, bool):
        raise TypeError("range inclusive must be a bool")
    # A cached declaration must never treat a boolean as an integer endpoint.
    from .query import _require_range_int

    return (reference, memory["column"], _require_range_int("start", memory["start"]),
            _require_range_int("end", memory["end"]), _require_range_int("step", memory["step"]),
            inclusive)


class NativePlanState:
    """Plan-local ownership; no result replay or process-global handle cache."""

    def __init__(self):
        self.lock = threading.Lock()
        self.key = None
        self.plan = None
        self.references = frozenset()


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


class NativeBackend:
    def __init__(self, allocation: ExecutionResources | None, limits, timeout=None, *, float_policy="strict", recursion_limit=1000):
        float_policy = normalize_float_policy(float_policy)
        recursion_limit = normalize_recursion_limit(recursion_limit)
        self.module = load_native()
        self.timeout = validate_timeout(timeout)
        self._plans = weakref.WeakSet()
        self._plans_lock = threading.Lock()
        # A shared client's administrator policy persists. Per-context/per-call
        # ceilings accompany every operation but cannot change the client policy.
        self.session = self.module.Session(
            None if allocation is None else native_resources(self.module, allocation),
            memory_limit_bytes=None if limits is None else limits.memory_bytes,
            parallelism_limit=None if limits is None else limits.max_parallelism,
            float_policy=float_policy,
            recursion_limit=recursion_limit,
        )

    def command(self, args):
        return _checked_native_call(self.session.command, args, timeout=self.timeout)

    def declaration(self, frame, spill=None, *, inspect_only=False):
        from ._connected import native_declaration
        if isinstance(spill, Mapping):
            spill = json.dumps(dict(spill), sort_keys=True)
        return native_declaration(self, frame, spill, inspect_only=inspect_only)

    def explain(self, frame, *, check):
        """Inspect exactly the native binding used by this frame's actions."""
        from .errors import ShardLoomCommandError

        try:
            plan = self.declaration(frame, inspect_only=True)
            fields = _checked_native_call(plan.declaration_fields)
        except ShardLoomCommandError as error:
            # Binding normally runs inside an action. Preserve its diagnostic
            # and identify this call as inspection even when binding fails.
            report = OutputEnvelope.from_json({**error.envelope.raw, "command": "explain"})
            if check:
                raise ShardLoomCommandError(("shardloom._native", "explain"),
                    error.returncode, report, error.stderr) from error
            return report
        def describe_count(field, noun):
            count = fields[field]
            return f"{count} {noun}" if count == "1" else f"{count} {noun}s"

        sources = describe_count("source_count", "distinct source")
        relations = describe_count("bound_relation_count", "direct relation binding")
        repeated = describe_count("repeated_source_count", "source")
        summary = f"Native declaration with {sources} and {relations}"
        return OutputEnvelope.from_field_mapping(
            {**fields, "explain_scope": "native_declaration", "python_execution_transport": "native",
             "runtime_execution": False, "data_read": False, "write_io": False,
             "fallback_attempted": False, "external_engine_invoked": False},
            command="explain", summary=summary,
            human_text=(
                f"{summary}. The declaration references {repeated} more than once. "
                "No inputs were opened. Physical planning and resource admission "
                "are deferred to the action."
            ),
        )

    def schema(self, frame, allocation):
        from ._result_schema import schema_fields

        raw = _checked_native_call(self.declaration(frame).schema_json,
            resources=native_resources(self.module, allocation), timeout=self.timeout)
        return schema_fields(raw, "vortex.dtype.serde.v1")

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
                if state.plan is not None:
                    _checked_native_call(state.plan.release_prepared)
                state.key, state.plan = None, None

    def from_arrow(self, producer, allocation):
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

    def route(self, request, allocation, *, check):
        """Inspect a bound action without turning live owners into CLI source paths."""
        from .client import PublicWorkflowRoute
        from .errors import ShardLoomCommandError

        try:
            resources = None if allocation is None else native_resources(self.module, allocation)
            fields = self._plan(request, allocation, resources=resources, inspect_only=True)
        except Exception as error:
            envelope = error.envelope if isinstance(error, ShardLoomCommandError) else _failure(error, check=False)
            report = OutputEnvelope.from_json({**envelope.raw, "command": "route"})
        else:
            blocked = fields["route_status"] == "blocked"
            summary = fields.get("action_diagnostic", "Bound native action. Physical planning and memory admission are pending.")
            report = OutputEnvelope.from_field_mapping(
                {**fields, "python_execution_transport": "native"}, command="route",
                status="unsupported" if blocked else "success", summary=summary, human_text=summary,
            )
        if report.is_error and check:
            raise ShardLoomCommandError(("shardloom._native", "route"), 2, report, "")
        return PublicWorkflowRoute(report)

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
        if request.get("bounded") is False:
            raise ValueError("native execution requires bounded resource admission")
        statement = request.get("sql_statement")
        if (operation_options or not statement
                or request.get("execution_policy", "vortex_middle") != "vortex_middle"
                or request.get("materialization_policy", "bounded") != "bounded"):
            return self._workflow_plan(request, allocation)
        if not isinstance(statement, str) or not statement.strip():
            raise ValueError("native execution requires a complete SQL or DataFrame plan")
        spill = request.get("spill")
        if isinstance(spill, Mapping):
            spill = json.dumps(dict(spill), sort_keys=True)
        bindings = dict(request.get("source_bindings") or {})
        reference = request.get("input_uri")
        if reference is not None:
            reference = str(reference)
            bindings.setdefault(reference, {
                "input_format": request.get("input_format"),
                "source_schema": request.get("source_schema"),
            })
        from ._batches import validate_inputs

        inputs = request.get("input_batches") or {}
        validate_inputs(bindings, inputs)
        files, tables, sources, declarations, batches, ranges = [], [], [], [], [], []
        for reference, binding in bindings.items():
            table_format = binding.get("input_format")
            selection = binding.get("table_snapshot")
            if selection is not None:
                if table_format not in {"iceberg", "delta", "hudi"}:
                    raise ValueError("table_snapshot requires an Iceberg, Delta, or Hudi source")
                if not isinstance(selection, Mapping):
                    raise TypeError("table_snapshot must be a mapping")
                unknown = set(selection) - {"snapshot_id", "version", "instant"}
                if unknown:
                    raise ValueError("table_snapshot contains unknown selectors")
                expected = {"iceberg": "snapshot_id", "delta": "version", "hudi": "instant"}[table_format]
                if any(value is not None and name != expected for name, value in selection.items()):
                    raise ValueError(f"{table_format} sources accept only {expected}")
                selected = selection.get(expected)
                if selected is not None:
                    if expected == "instant":
                        if not isinstance(selected, str):
                            raise TypeError("instant must be a string")
                        if not selected or len(selected) > 32 or not selected.isascii() or not selected.isdigit():
                            raise ValueError("instant must contain 1 to 32 ASCII digits")
                    else:
                        if isinstance(selected, bool) or not isinstance(selected, int):
                            raise TypeError(f"{expected} must be an integer")
                        minimum, maximum = (-(1 << 63), (1 << 63) - 1) if expected == "snapshot_id" else (0, (1 << 64) - 1)
                        if not minimum <= selected <= maximum:
                            raise ValueError(f"{expected} exceeds its identifier domain")
            if binding.get("input_format") in {"iceberg", "delta", "hudi"} and (
                binding.get("source_schema") is not None or binding.get("memory_input") is not None
                or binding.get("native_input") is not None
            ):
                raise ValueError("table sources cannot declare source_schema or memory_input")
            owner = binding.get("native_input")
            if owner is not None:
                if "memory_input" in binding:
                    raise ValueError("a native source cannot also declare memory_input")
                sources.append((reference, owner))
                declarations.append((reference, "native", id(owner)))
            elif "memory_input" in binding:
                memory = binding["memory_input"]
                if memory.get("kind") == "batches":
                    producer = inputs[reference]
                    fields = _native_fields(producer._types)
                    streaming = memory.get("streaming", False)
                    batches.append((reference, producer, fields, streaming))
                    declarations.append((reference, "batches", id(producer), tuple(fields), streaming))
                elif memory.get("kind") == "range":
                    declared = _range_declaration(reference, memory)
                    ranges.append(declared)
                    declarations.append((reference, "range", declared))
                else:
                    raise ValueError("native object input requires a native owner")
            else:
                from .client import _schema_command_arg
                format_name = binding.get("input_format")
                if not isinstance(format_name, str):
                    raise ValueError(f"source {reference!r} requires input_format")
                if format_name in {"iceberg", "delta", "hudi"}:
                    if binding.get("source_schema") is not None:
                        raise ValueError("table sources cannot declare source_schema")
                    selection = dict(binding.get("table_snapshot") or {})
                    tables.append((reference, format_name, selection.get("snapshot_id"),
                                   selection.get("version"), selection.get("instant")))
                    declarations.append((reference, format_name, tuple(sorted(selection.items()))))
                else:
                    schema = _schema_command_arg(binding.get("source_schema"))
                    files.append((reference, format_name, schema))
                    declarations.append((reference, format_name, schema))
        state = request.get("_native_plan") or NativePlanState()
        with self._plans_lock:
            self._plans.add(state)
        key = (id(self), statement, tuple(declarations), spill)
        with state.lock:
            if state.key == key:
                return state.plan
            plan = self.session.sql(
                statement, files=files, tables=tables, sources=sources,
                batches=batches, ranges=ranges, spill=spill,
            )
            state.key, state.plan = key, plan
            return plan

    def _workflow_plan(self, request, allocation):
        from .client import (
            _append_public_vortex_payload_args, _iter_fanout_outputs,
            _schema_command_arg, _source_bindings_command_arg,
        )

        bindings = request.get("source_bindings") or {}
        if any("native_input" in binding or "memory_input" in binding
               for binding in bindings.values()):
            raise ValueError(
                "declared memory inputs require a complete SQL declaration; "
                "separate native operator options are not consumed"
            )
        args = [request.get("surface", "python"), "--bounded", "true"]
        for name, flag, default in (
            ("input_uri", "--input", None), ("input_format", "--input-format", None),
            ("sql_statement", "--sql", None), ("plan_summary", "--plan", None),
            ("requested_output", "--request", "collect"), ("output_ref", "--output", None),
            ("execution_policy", "--execution-policy", "vortex_middle"),
            ("materialization_policy", "--materialization-policy", "bounded"),
            ("evidence_level", "--evidence-level", "runtime_smoke"),
        ):
            value = request.get(name, default)
            if value is not None:
                args.extend((flag, str(value)))
        for flag, value in (
            ("--source-schema", _schema_command_arg(request.get("source_schema"))),
            ("--source-bindings", _source_bindings_command_arg(bindings)),
        ):
            if value is not None:
                args.extend((flag, value))
        if request.get("allow_overwrite"):
            args.append("--allow-overwrite")
        for format_name, path in _iter_fanout_outputs(request.get("fanout_outputs")):
            args.extend(("--fanout-output", f"{format_name}={path}"))
        option_names = (
            "native_vortex_operation_family", "native_vortex_right_input",
            "vortex_primitive", "vortex_predicate", "vortex_columns",
            "vortex_source_order_limit", "vortex_sample_seed", "vortex_sample_fraction",
            "vortex_sample_replacement", "vortex_sample_weight_column", "vortex_duplicate_keep",
            "vortex_deduplicate_key_columns", "vortex_expression_projection",
            "vortex_melt_projection", "vortex_explode_projection", "vortex_pivot_projection",
            "vortex_rolling_window", "vortex_sort_rows", "vortex_aggregate",
        )
        _append_public_vortex_payload_args(
            args, **{name: request.get(name) for name in option_names},
            resources=allocation, spill=request.get("spill"),
        )
        state = request.get("_native_plan") or NativePlanState()
        with self._plans_lock:
            self._plans.add(state)
        key = (id(self), "workflow", tuple(args))
        with state.lock:
            if state.key == key:
                return state.plan
            plan = self.session.workflow(args)
            state.key, state.plan = key, plan
            return plan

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
                from .client import _iter_fanout_outputs
                fanout = _iter_fanout_outputs(request.get("fanout_outputs"))
                options = dict(overwrite=request.get("allow_overwrite", False),
                               resources=resources, timeout=_remaining(deadline))
                if fanout:
                    from .query import _public_write_request_for_format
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
        return NativeBatchIterator(self, request, allocation, batch_rows)


def _batch_schema(fields):
    from ._result_schema import ResultType

    def dtype(value):
        name = value["type"]
        if name in {"point", "linestring", "polygon"}:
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
        elif name in {"sparse_vector", "quantized_vector"}:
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
        from .query import _result_to_pandas
        import pandas
        return _result_to_pandas(self, pandas)

    def to_numpy(self):
        from .query import _result_to_numpy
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
                resources = native_resources(self._backend.module, self._allocation)
                plan = self._backend._plan(self._request, self._allocation, resources=resources)
                stream_options = dict(
                    resources=resources,
                    timeout=_remaining(self._deadline),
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
                    self.report = PublicWorkflowExecution(execution_envelope(fields))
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
                _failure(error, check=True)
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
