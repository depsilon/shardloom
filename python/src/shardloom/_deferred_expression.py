# SPDX-License-Identifier: Apache-2.0
"""Defer native constructors until a DataFrame has a session.

Portable statements retain their public spelling. Only constructors whose
operands are all typed bind here. SQL fragments, qualified references, and
expressions with relational scope belong to the SQL binder as a unit.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from ._exports import deferred_exports

if TYPE_CHECKING:
    from ._column_expression import ColumnExpression as ColumnExpression, PredicateExpression as PredicateExpression
    from ._reductions import GroupedLazyFrame as GroupedLazyFrame, Measure as Measure
    from ._scalar_declaration import (
        Scalar as Scalar, alias as alias, call as call, column as column,
        compose as compose, literal as literal,
    )
    from ._sql_sources import SqlRelation as SqlRelation
    from ._window_expressions import WindowProjection as WindowProjection


class ExpressionInputs:
    """Common marker for declarations carrying sources and execution limits."""

    __slots__ = ()


def attach(result, declaration):
    # Private, non-init fields keep public construction and repr stable.
    # dataclasses.replace(sql=...) also discards the old declaration.
    object.__setattr__(result, "_declaration", declaration)
    return result


# Share the lazy type owners with the public frame annotations, so runtime
# type resolution works without loading every constructor on an ordinary read.
_DECLARATIONS = {
    **dict.fromkeys((
        "Scalar", "column", "literal", "call", "compose", "alias",
        "_column", "_literal", "_call",
    ), "_scalar_declaration"),
    "ColumnExpression": "_column_expression", "PredicateExpression": "_column_expression",
    "GroupedLazyFrame": "_reductions", "Measure": "_reductions", "SqlRelation": "_sql_sources",
    "WindowProjection": "_window_expressions",
}
__getattr__, __dir__, __all__ = deferred_exports(globals(), _DECLARATIONS)
