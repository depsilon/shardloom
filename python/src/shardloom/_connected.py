"""Bind an immutable DataFrame graph to its existing Rust session."""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal

from ._temporal import temporal_parts
from ._workflow_io import input_columns, unique_sources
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


def _typed_stage(module, parent, relation, group, columns):
    """Compose native operators on the retained parent, without opening it."""
    from .query import _limit_operation_parts, _parse_sort_operation_values, _plain_column_name
    from ._workflow_stages import computed_columns, output_columns, unary_request

    def input_relation():
        return parent.as_relation() if relation is None else relation

    operation = group[0]
    kind = operation.kind
    if group[-1].kind == "aggregate" and group[-1]._declaration:
        from ._reductions import group_keys

        keys = group_keys(operation)
        if keys is None:
            return None
        measures = group[-1]._declaration
        relation = input_relation().aggregate(list(keys), [item.bind(module) for item in measures])
        return relation, (*keys, *(item.name for item in measures))
    if kind == "set_index":
        return relation, columns
    if kind == "with_column" and operation._declaration:
        # An unknown or scoped schema needs the native SQL binder to expand
        # REPLACE OR ADD. Never guess a wildcard's fields on the client.
        if columns is None or not all(_plain_column_name(name) for name in columns):
            return None
        node, = operation._declaration
        columns = computed_columns(columns, node.name)
        relation = input_relation().project([
            (name, node.bind(module) if name == node.name else module.Expression.column(name))
            for name in columns
        ])
    elif kind == "select" and operation._declaration:
        if not isinstance(operation._declaration, tuple):
            return operation._declaration.bind(module, input_relation())
        expressions = [(node.name, node.bind(module)) for node in operation._declaration]
        relation = input_relation().project(expressions)
        columns = tuple(name for name, _ in expressions)
    elif kind == "filter" and operation._declaration:
        predicate, = operation._declaration
        relation = input_relation().filter(predicate.bind(module))
    elif kind == "sort":
        direction, keys, nulls = _parse_sort_operation_values(operation.values)
        if not keys or not all(_plain_column_name(key) for key in keys):
            return None
        relation = input_relation().sort([(key, direction == "desc", nulls) for key in keys])
    elif kind == "limit":
        parts = _limit_operation_parts(operation.values)
        if parts is None:
            raise ValueError("invalid DataFrame limit")
        count, offset = parts
        relation = input_relation().limit(int(count), offset=int(offset))
    elif request := unary_request(operation):
        relation = input_relation().unary(request.function, request.options, keep=request.keep)
        columns = output_columns(operation, columns)
    else:
        return None
    return relation, columns


def _source_plan(backend, source, binding_for, spill):
    root = source.relation
    if root is None:
        arguments = _input_arguments((source,), binding_for)
        parents = [plan for _, plan in arguments.pop("relations")]
        if parents:
            return parents[0]
        scan = backend.module.Relation.scan(source.uri)
        return backend.session.plan(scan, **arguments, spill=spill)
    relations = [(name, binding_for(value).plan) for name, value in root.relations]
    if root._declaration is not None:
        # Preserve both owners even for a repeated or one-shot input. Schema
        # alignment, coercion and membership stay in the native set binder.
        left, right = (plan for _, plan in relations)
        relation = left.as_relation().set_operation(right.as_relation(), kind=root._declaration)
        return backend.session.plan(relation, inputs=[left, right], spill=spill)
    parameters = [(name, native_parameter(backend.module, value)) for name, value in root.parameters]
    return backend.session.sql(
        root.statement, **_input_arguments(root.source_bindings, binding_for, relations=relations),
        parameters=parameters, spill=spill,
    )


class _Binding:
    __slots__ = ("plan", "references")

    def __init__(self, plan, references):
        self.plan = plan
        self.references = references


def _bind_stages(backend, current, binding, binding_for, spill):
    """Lower this frame's operations over its already-bound source."""
    from ._native_backend import _checked_native_call
    from ._workflow_stages import output_columns, stage_groups

    plan, references = binding.plan, set(binding.references)
    columns = input_columns(current.source)
    relation = None
    for _, group in stage_groups(current.operations):
        operation = group[0]
        if operation.kind == "group_by" and len(group) == 1:
            raise ValueError("group_by requires an aggregate before execution")
        typed = _checked_native_call(_typed_stage, backend.module, plan, relation, group, columns)
        if typed is not None:
            relation, columns = typed
            continue
        if relation is not None:
            # Attach the parent owners once per contiguous group. The
            # declaration alone cannot retain a one-shot input producer.
            plan = _checked_native_call(backend.session.plan, relation, inputs=[plan], spill=spill)
            relation = None
        if operation.kind == "observe":
            plan = _checked_native_call(plan.observe, operation.values[0], list(operation.values[1:]))
            continue
        if operation.kind == "application_batch":
            function = operation.batch_function
            plan = _checked_native_call(plan.map_batches, function._for_client(current.client))
            columns = output_columns(operation, columns)
            continue
        from ._relational_sql import _render_group
        relations = [("__sl_input", plan)]
        if operation.right_frame is not None:
            child = binding_for(operation.right_frame)
            relations.append(("__sl_right", child.plan))
            references.update(child.references)
        rendered = _render_group(
            "SELECT * FROM __sl_input", group, columns, 0, bound_source="__sl_input",
            bound_right="__sl_right" if operation.right_frame is not None else None,
        )
        if rendered is None:
            raise ValueError("DataFrame stage has no admitted native relational lowering")
        extra = tuple(item for op in group for item in op.source_bindings if item.uri not in references)
        plan = _checked_native_call(backend.session.sql, rendered.statement,
            **_input_arguments(extra, binding_for, relations=relations), spill=spill)
        references = set(plan.source_references)
        columns = rendered.columns
    if relation is not None:
        plan = _checked_native_call(backend.session.plan, relation, inputs=[plan], spill=spill)
    return _Binding(plan, frozenset(references))


def native_declaration(backend, frame, spill=None, *, inspect_only=False):
    """Bind the immutable relation graph once in dependency order, without I/O."""
    from ._native_backend import _checked_native_call

    # A frozen frame and its source each own a distinct state. Replacing a
    # declaration (including its snapshot) creates a fresh state. Only the
    # session and spill options can vary across uses of the same owner.
    key = (id(backend), spill)
    root = frame._native_plan
    with root.lock:
        if root.key == key and root.plan is not None:
            return root.plan

    # Hold the exact binding we saw, even if another action prepares the same
    # child with different spill options before its parent has been lowered.
    bound = {}

    def binding_for(owner):
        return bound[owner._native_plan]

    def publish_locked(state, binding):
        bound[state] = binding
        if not inspect_only:
            state.key, state.plan, state.references = key, binding.plan, binding.references
            with backend._plans_lock:
                backend._plans.add(state)

    def source_binding(source):
        state = source._native_plan
        if state not in bound:
            with state.lock:
                if state.key == key and state.plan is not None:
                    bound[state] = _Binding(state.plan, state.references)
                else:
                    plan = _checked_native_call(_source_plan, backend, source, binding_for, spill)
                    publish_locked(state, _Binding(plan, frozenset(plan.source_references)))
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
            with state.lock:
                if state.key == key and state.plan is not None:
                    bound[state] = _Binding(state.plan, state.references)
                    continue
            # Reject conflicting sources before binding any child.
            declared = unique_sources(current._declared_sources())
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
        source = source_binding(current.source)
        binding = _bind_stages(backend, current, source, binding_for, spill) if current.operations else source
        with state.lock:
            publish_locked(state, binding)
    return bound[root].plan
