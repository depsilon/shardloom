# SPDX-License-Identifier: Apache-2.0
"""Bind public request mappings on the same native session as lazy frames."""

from __future__ import annotations

from ._native_backend import NativePlanState, _spill_argument
from ._native_inputs import NativeInputs
from ._workflow_io import _TABLE_SELECTORS


def bind_request(backend, request, allocation, operation_options):
    """Validate all options and source identities before looking up a plan."""
    if request.get("bounded") is False:
        raise ValueError("native execution requires bounded resource admission")
    statement = request.get("sql_statement")
    if (operation_options or not statement
            or request.get("execution_policy", "vortex_middle") != "vortex_middle"
            or request.get("materialization_policy", "bounded") != "bounded"):
        return workflow_plan(backend, request, allocation)
    if not isinstance(statement, str) or not statement.strip():
        raise ValueError("native execution requires a complete SQL or DataFrame plan")
    spill = _spill_argument(request.get("spill"))
    arguments, declarations = request_arguments(request)
    return _bind(backend, request, (statement, declarations),
                 backend.session.sql, statement, **arguments, spill=spill)


def workflow_plan(backend, request, allocation):
    from ._workflow_arguments import workflow_arguments

    bindings = request.get("source_bindings") or {}
    if any("native_input" in binding or "memory_input" in binding
           for binding in bindings.values()):
        raise ValueError(
            "declared memory inputs require a complete SQL declaration; "
            "separate native operator options are not consumed"
        )
    # The public workflow binder and subprocess command share every option.
    options = dict(request)
    for name in (
        "_native_frame", "_native_plan", "input_batches", "output_window_bytes",
        "check", "memory_gb", "memory_bytes", "max_parallelism",
    ):
        options.pop(name, None)
    options.setdefault("surface", "python")
    options.update(bounded=True, resources=allocation)
    args = workflow_arguments(**options)
    return _bind(backend, request, ("workflow", tuple(args)), backend.session.workflow, args)


def _bind(backend, request, identity, declare, *args, **kwargs):
    state = request.get("_native_plan") or NativePlanState()
    # Workflows retain their complete argument vector in the identity.
    # Only typed SQL declarations have an independent spill policy.
    spill = kwargs.get("spill")
    with state.lock:
        plan = state.lookup(backend, identity, spill)
        if plan is None:
            plan = declare(*args, **kwargs)
            state.publish(backend, identity, plan, spill)
        return plan


def request_arguments(request):
    """Validate the external mapping before consulting its cached declaration."""
    bindings = dict(request.get("source_bindings") or {})
    reference = request.get("input_uri")
    if reference is not None:
        bindings.setdefault(str(reference), {
            "input_format": request.get("input_format"),
            "source_schema": request.get("source_schema"),
        })
    producers = request.get("input_batches") or {}
    if producers or any("memory_input" in b for b in bindings.values()):
        from ._batch_input import validate_inputs

        validate_inputs(bindings, producers)
    args = NativeInputs(cache_key=True)
    for ref, binding in bindings.items():
        format_name = binding.get("input_format")
        selection = binding.get("table_snapshot")
        if selection is not None and format_name not in _TABLE_SELECTORS:
            raise ValueError("table_snapshot requires an Iceberg, Delta, or Hudi source")
        owner = binding.get("native_input")
        if format_name in _TABLE_SELECTORS:
            if (binding.get("source_schema") is not None or binding.get("memory_input") is not None
                    or owner is not None):
                raise ValueError("table sources cannot declare source_schema or memory_input")
            args.table(ref, format_name, {} if selection is None else selection)
        elif owner is not None:
            if "memory_input" in binding:
                raise ValueError("a native source cannot also declare memory_input")
            args.native(ref, owner)
        elif "memory_input" in binding:
            args.memory(ref, binding["memory_input"], producers.get(ref))
        else:
            args.file(ref, format_name, binding.get("source_schema"))
    return args.arguments(), tuple(args.declarations)
