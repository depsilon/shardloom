# SPDX-License-Identifier: Apache-2.0
"""Lower optional frame operations over the same native declaration and source owners."""

from __future__ import annotations

from . import _connected
from ._native_backend import _checked_native_call
from ._workflow_io import input_columns
from ._workflow_stages import computed_columns, output_columns, stage_groups, unary_request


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


def bind_stages(backend, current, plan, binding_for, spill):
    """Lower this frame's operations over its already-bound source."""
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
            relations.append(("__sl_right", binding_for(operation.right_frame)))
        rendered = _render_group(
            "SELECT * FROM __sl_input", group, columns, 0, bound_source="__sl_input",
            bound_right="__sl_right" if operation.right_frame is not None else None,
        )
        if rendered is None:
            raise ValueError("DataFrame stage has no admitted native relational lowering")
        # Native plans already own the exact bound inputs. Only an extra
        # inline source needs a name check against the actual parent plans.
        extra = ()
        if any(op.source_bindings for op in group):
            references = {name for _, parent in relations for name in parent.source_references}
            extra = tuple(item for op in group for item in op.source_bindings if item.uri not in references)
        plan = _checked_native_call(backend.session.sql, rendered.statement,
            **_connected._input_arguments(extra, binding_for, relations=relations), spill=spill)
        columns = rendered.columns
    if relation is not None:
        plan = _checked_native_call(backend.session.plan, relation, inputs=[plan], spill=spill)
    return plan
