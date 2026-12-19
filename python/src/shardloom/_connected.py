"""Inert relation binding and context-local names for the shared native engine."""

from __future__ import annotations

import re
import threading
from collections.abc import Mapping
from dataclasses import replace
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from typing import NamedTuple

from ._temporal import temporal_parts
from ._workflow_io import (
    _TABLE_SELECTORS, _prepare_vortex_schema_hints, _public_workflow_input_format,
    input_columns, unique_sources,
)
from ._workflow_stages import computed_columns, output_columns, stage_groups, unary_request


def identifier(value, *, label="relation name"):
    if not isinstance(value, str) or re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", value) is None:
        raise ValueError(f"{label} must be an ordinary SQL identifier")
    return value.lower()


def normalize_relations(relations, client):
    from .query import LazyFrame

    if relations is None:
        return ()
    if not isinstance(relations, Mapping):
        raise TypeError("relations must map names to lazy DataFrames")
    values = {}
    for name, frame in relations.items():
        name = identifier(name)
        if name in values:
            raise ValueError(f"duplicate relation name {name!r}")
        if not isinstance(frame, LazyFrame):
            raise TypeError(f"relation {name!r} must be a lazy DataFrame")
        if frame.client is not client:
            raise ValueError("relation belongs to another context; use the same execution owner")
        values[name] = frame
    return tuple(values.items())


_PLAIN_SCALARS = (type(None), bool, int, float, str, bytes, date, datetime, Decimal)


def _is_typed_parameter(value):
    # Plain SQL parameters and DataFrame literals need no schema constructors.
    if type(value) in _PLAIN_SCALARS:
        return False
    from .types import _ScalarParameter
    return type(value) is _ScalarParameter


def normalize_parameters(parameters):
    if parameters is None:
        return ()
    if not isinstance(parameters, Mapping):
        raise TypeError("parameters must map names to typed scalar values")
    values = []
    for name, value in parameters.items():
        identifier(name, label="parameter name")
        typed = _is_typed_parameter(value)
        scalar = value.value if typed else value
        temporal_parameter = typed and temporal_parts(value.dtype.name) is not None
        if type(scalar) not in _PLAIN_SCALARS and not (temporal_parameter and type(scalar) in (time, timedelta)):
            raise TypeError(f"parameter {name!r} requires a supported scalar value")
        if type(scalar) is datetime and scalar.tzinfo is not None and not temporal_parameter:
            raise ValueError("timestamp parameters currently require a naive microsecond timestamp; timezone conversion is explicit")
        if type(scalar) is Decimal and not scalar.is_finite():
            raise ValueError("decimal parameters must be finite")
        values.append((name, value))
    return tuple(values)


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


class Catalog:
    """Temporary immutable plan snapshots owned by one explicit context.

    Registering a view never reads data. Replacement and drop affect future
    bindings; already constructed queries keep their relation/source owners.
    """

    def __init__(self, client):
        self._client = client
        self._views = {}
        self._lock = threading.RLock()

    def register(self, name, frame, *, replace=False):
        if not isinstance(replace, bool):
            raise TypeError("replace must be a bool")
        name, frame = normalize_relations({name: frame}, self._client)[0]
        self._client._ensure_open()
        if self._client.transport != "native":
            raise ValueError("temporary catalogs require the in-process native transport")
        # Parsing and binding are inert; no schema/payload or producer is opened.
        self._client._native_backend_for().declaration(frame)
        with self._lock:
            if name in self._views and not replace:
                raise ValueError(f"relation {name!r} already exists; use replace=True")
            self._views[name] = frame
        return frame

    def table(self, name):
        name = identifier(name)
        self._client._ensure_open()
        with self._lock:
            try:
                return self._views[name]
            except KeyError:
                raise KeyError(f"unknown relation {name!r}") from None

    def list(self):
        self._client._ensure_open()
        with self._lock:
            return tuple(sorted(self._views))

    def drop(self, name, *, if_exists=False):
        name = identifier(name)
        self._client._ensure_open()
        if not isinstance(if_exists, bool):
            raise TypeError("if_exists must be a bool")
        with self._lock:
            if name not in self._views:
                if if_exists:
                    return False
                raise KeyError(f"unknown relation {name!r}")
            del self._views[name]
        return True

    def schema(self, name, **resources):
        """Explicit schema inspection under the selected action's resources."""
        return self.table(name).schema(**resources)

    def bindings(self, relations=None):
        local = normalize_relations(relations, self._client)
        with self._lock:
            result = dict(self._views)
        result.update(local)
        return result

    def clear(self):
        with self._lock:
            self._views.clear()


def _input_arguments(sources, binding_for, *, relations=()):
    from ._native_backend import _native_fields, _range_declaration
    from .client import _schema_command_arg

    files, tables, owners, batches, ranges = [], [], [], [], []
    relations = list(relations)
    seen = set()
    for source in sources:
        if source.uri in seen:
            continue
        seen.add(source.uri)
        if source._bound_frame is not None:
            relations.append((source.uri, binding_for(source._bound_frame).plan))
        elif source.native_input is not None:
            owners.append((source.uri, source.native_input))
        elif source.memory_input:
            memory = dict(source.memory_input)
            if memory["kind"] == "range":
                ranges.append(_range_declaration(source.uri, memory))
            elif memory["kind"] == "batches":
                producer = source.batch_input
                batches.append((source.uri, producer, _native_fields(producer._types), memory.get("streaming", False)))
            else:
                raise ValueError("native object input requires an owned native source")
        else:
            format_name = _public_workflow_input_format(source)
            if format_name in _TABLE_SELECTORS:
                selection = dict(source.table_snapshot)
                tables.append((source.uri, format_name, selection.get("snapshot_id"),
                               selection.get("version"), selection.get("instant")))
            else:
                hints = _prepare_vortex_schema_hints(source)
                files.append((source.uri, format_name, _schema_command_arg(hints)))
    return dict(files=files, tables=tables, sources=owners, batches=batches, ranges=ranges, relations=relations)


def _dependencies(frame, declared):
    root = frame.source.relation
    if root is not None:
        yield from (relation for _, relation in root.relations)
    yield from (source._bound_frame for source in declared if source._bound_frame is not None)


def _typed_stage(module, parent, relation, group, columns):
    """Compose native operators on the retained parent, without opening it."""
    from .query import _limit_operation_parts, _parse_sort_operation_values, _plain_column_name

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


class _Binding(NamedTuple):
    plan: object
    references: frozenset[str]


def _bind_stages(backend, current, binding, binding_for, spill):
    """Lower this frame's operations over its already-bound source."""
    from ._native_backend import _checked_native_call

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
            group = (replace(operation, right_statement="SELECT * FROM __sl_right"), *group[1:])
        rendered = _render_group("SELECT * FROM __sl_input", group, columns,
                                 0,
                                 bound_source="__sl_input")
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
