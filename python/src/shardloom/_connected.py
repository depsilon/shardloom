"""Bind an immutable DataFrame graph to its existing Rust session."""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal

from ._workflow_io import unique_sources
from ._native_inputs import graph_arguments as _input_arguments


_PLAIN_SCALARS = (type(None), bool, int, float, str, bytes, date, datetime, Decimal)


def _is_typed_parameter(value):
    # Plain SQL parameters and DataFrame literals need no schema constructors.
    if type(value) in _PLAIN_SCALARS:
        return False
    from .types import _ScalarParameter
    return type(value) is _ScalarParameter


def native_parameter(module, value):
    expression = module.Expression
    if _is_typed_parameter(value):
        from ._temporal import temporal_parts
        dtype = value.dtype
        name = f"decimal128({dtype.parameters[0]},{dtype.parameters[1]})" if dtype.name == "decimal128" else dtype.name
        if value.value is not None and temporal_parts(name) is not None:
            from ._input_schema import temporal_input_value
            ticks = temporal_input_value(name, value.value)
            if name == "date32":
                return expression.date32(ticks)
            if name == "timestamp_micros":
                return expression.timestamp_micros(ticks)
            return expression.temporal(ticks, name)
        return native_parameter(module, value.value).cast(name)
    if type(value) is Decimal:
        sign, digits, exponent = value.as_tuple()
        scale = max(0, -exponent)
        precision = max(len(digits) + max(0, exponent), scale, 1)
        if precision > 38 or scale > 38:
            raise ValueError("decimal parameter exceeds Decimal128 precision/scale")
        unscaled = 0
        for digit in digits:
            unscaled = unscaled * 10 + digit
        unscaled *= 10 ** max(0, exponent)
        return expression.decimal128(-unscaled if sign else unscaled, precision, scale)
    if type(value) is datetime:
        delta = value - datetime(1970, 1, 1)
        micros = (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds
        return expression.timestamp_micros(micros)
    if type(value) is date:
        return expression.date32((value - date(1970, 1, 1)).days)
    return expression.literal(value)


def _dependencies(frame, declared):
    root = frame.source.relation
    if root is not None:
        yield from (relation for _, relation in root.relations)
    yield from (source._bound_frame for source in declared if source._bound_frame is not None)


def _source_plan(backend, source, binding_for, spill):
    root = source.relation
    if root is None:
        arguments = _input_arguments((source,), binding_for)
        parents = arguments.pop("relations")
        if parents:
            return parents[0][1]
        scan = backend.module.Relation.scan(source.uri)
        return backend.session.plan(scan, **arguments, spill=spill)
    relations = [(name, binding_for(value)) for name, value in root.relations]
    if root._declaration is not None:
        # Preserve both owners even for a repeated or one-shot input. Schema
        # alignment, coercion and membership stay in the native set binder.
        left, right = (plan for _, plan in relations)
        relation = left.as_relation().set_operation(right.as_relation(), kind=root._declaration)
        return backend.session.plan(relation, inputs=[left, right], spill=spill)
    parameters = [
        (name, native_parameter(backend.module, value)) for name, value in root.parameters
    ] if root.parameters else None
    arguments = _input_arguments(root.source_bindings, binding_for, relations=relations)
    if parameters is not None:
        arguments["parameters"] = parameters
    return backend.session.sql(root.statement, **arguments, spill=spill)


def native_declaration(backend, frame, spill=None, *, inspect_only=False):
    """Bind the immutable relation graph once in dependency order, without I/O."""
    from ._native_backend import _checked_native_call

    # A frame without operations shares its immutable source's owner.
    # Each immutable owner already identifies its declaration inside
    # one backend's registry. Only the execution policy varies.
    root = frame._native_plan
    with root.lock:
        plan = root.lookup(backend, None, spill, inspect_only)
        if plan is not None:
            return plan

    # Hold the exact native plan we saw, even if another action prepares the same
    # child with different spill options before its parent has been lowered.
    bound = {}

    def binding_for(owner):
        return bound[owner._native_plan]

    def publish_locked(state, plan):
        bound[state] = plan
        if not inspect_only:
            state.publish(backend, None, plan, spill)

    def source_binding(source):
        state = source._native_plan
        if state not in bound:
            with state.lock:
                plan = state.lookup(backend, None, spill, inspect_only)
                if plan is not None:
                    bound[state] = plan
                else:
                    plan = _checked_native_call(_source_plan, backend, source, binding_for, spill)
                    publish_locked(state, plan)
        return bound[state]

    pending = [(frame, False)]
    active = set()
    while pending:
        current, ready = pending.pop()
        state = current._native_plan
        if state in bound:
            continue
        if not ready:
            if state in active:
                raise ValueError("cyclic relation declaration is not supported")
            if state is not root:
                with state.lock:
                    plan = state.lookup(backend, None, spill, inspect_only)
                if plan is not None:
                    bound[state] = plan
                    continue
            # Reject conflicting sources before binding any child.
            declared = current._declared_sources()
            if len(declared) > 1:
                declared = unique_sources(declared)
            active.add(state)
            pending.append((current, True))
            children = {}
            for child in _dependencies(current, declared):
                if child.client is not frame.client:
                    raise ValueError("relation belongs to another context")
                if child._native_plan not in bound:
                    children[child._native_plan] = child
            pending.extend((child, False) for child in reversed(children.values()))
            continue
        active.remove(state)
        binding = source_binding(current.source)
        if current.operations:
            from ._native_stages import bind_stages
            binding = bind_stages(backend, current, binding, binding_for, spill)
            with state.lock:
                publish_locked(state, binding)
    return bound[root]
