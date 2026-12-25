# SPDX-License-Identifier: Apache-2.0
"""Defer native constructors until a DataFrame has a session.

Portable statements retain their public spelling. Only constructors whose
operands are all typed bind here. SQL fragments, qualified references, and
expressions with relational scope belong to the SQL binder as a unit.
"""

from __future__ import annotations

from datetime import datetime, timezone
from functools import partial
from typing import TYPE_CHECKING, Callable

from ._compat import dataclass
from ._exports import deferred_exports

if TYPE_CHECKING:
    from ._reductions import GroupedLazyFrame as GroupedLazyFrame, Measure as Measure
    from ._sql_sources import SqlRelation as SqlRelation
    from ._window_expressions import WindowProjection as WindowProjection


class ExpressionInputs:
    """Common marker for declarations carrying sources and execution limits."""

    __slots__ = ()


@dataclass(frozen=True, slots=True)
class Scalar:
    constructor: Callable
    children: tuple[Scalar, ...] = ()
    name: str | None = None
    aliased: bool = False

    def bind(self, module):
        # Use the extension's depth checks even for long Python expressions.
        # No Python values are computed here. The operators construct native
        # Expression nodes, just as they do for shardloom.native.col.
        pending = [(self, False)]
        values = []
        while pending:
            node, ready = pending.pop()
            if not node.children:
                values.append(node.constructor(module))
            elif ready:
                start = len(values) - len(node.children)
                values[start:] = [node.constructor(*values[start:])]
            else:
                pending.append((node, True))
                pending.extend((child, False) for child in reversed(node.children))
        return values[0]


def _column(name, module):
    return module.Expression.column(name)


def column(name):
    return Scalar(partial(_column, name), name=name) if "." not in name else None


def _literal(value, module):
    from ._connected import native_parameter

    return native_parameter(module, value)


def _literal_value(value):
    if isinstance(value, bytearray):
        value = bytes(value)
    if isinstance(value, datetime) and value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


def literal(value):
    return Scalar(partial(_literal, _literal_value(value)))


def _call(name, *args):
    return type(args[0]).call(name, list(args))


def _no_arguments(name, module):
    return module.Expression.call(name, [])


def call(name, *operands):
    if not operands:
        return Scalar(partial(_no_arguments, name))
    return compose(partial(_call, name), *operands)


def _list(values, module):
    from ._connected import native_parameter

    return module.Expression.list([native_parameter(module, value) for value in values])


def list_literal(values):
    cells = tuple(_literal_value(value) for value in values)
    return Scalar(partial(_list, cells))


def compose(constructor, *operands):
    if not operands or any(child is None or child.aliased for child in operands):
        return None
    return Scalar(constructor, operands)


def alias(child, name):
    if child is None or child.aliased:
        return None
    # Projection names are carried by the relation, not by a nested alias.
    return Scalar(child.constructor, child.children, name, True)


def attach(result, declaration):
    # Private, non-init fields keep public construction and repr stable.
    # dataclasses.replace(sql=...) also discards the old declaration.
    object.__setattr__(result, "_declaration", declaration)
    return result


# Share the lazy type owners with the public frame annotations, so runtime
# type resolution works without loading every constructor on an ordinary read.
_DECLARATIONS = {
    "GroupedLazyFrame": "_reductions", "Measure": "_reductions", "SqlRelation": "_sql_sources",
    "WindowProjection": "_window_expressions",
}
__getattr__, __dir__, __all__ = deferred_exports(globals(), _DECLARATIONS)
