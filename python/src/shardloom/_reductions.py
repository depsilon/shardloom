# SPDX-License-Identifier: Apache-2.0
"""Declare a reduction once for native composition and portable descriptions.

Only the public constructors can supply measure metadata. Never infer it from
SQL text or evaluate an expression in Python. The native binder owns types,
scope, source admission, aggregation semantics and execution.
"""

from __future__ import annotations

from dataclasses import field, replace

from . import _deferred_expression as deferred
from . import query as _query
from ._compat import dataclass
from .execution_resources import ExecutionResourceLimits


@dataclass(frozen=True, slots=True)
class Measure:
    function: str
    column: str | None
    secondary_column: str | None = None
    filter_column: str | None = None
    order_by: tuple[tuple[str, bool, str | None], ...] = ()
    separator: str | None = None
    quantile_level: float | None = None
    decimal_output: tuple[int, int, str] | None = None
    # The SQL binder can compute one reduction for several output names.
    # Preserve that scope by comparing complete measures without their names.
    name: str | None = field(default=None, compare=False)

    def bind(self, module):
        return module.AggregateMeasure(
            self.function, self.column, self.name, secondary_column=self.secondary_column,
            filter_column=self.filter_column, order_by=self.order_by,
            separator=self.separator, quantile_level=self.quantile_level,
            decimal_output=self.decimal_output,
        )


def _attach(result, measure):
    # init=False deliberately discards this proof when SQL text is replaced.
    object.__setattr__(result, "_measure", measure)
    return result


def _field(expression):
    from .query import _plain_column_name

    node = expression._declaration
    if node is None or node.aliased or not node.name or not _plain_column_name(node.name):
        return None
    if node.name.lower() in {"distinct", "exists"}:
        return None
    return node.name


def declare(result, function, *operands, order_by=(), separator=None, **options):
    if separator is not None and type(separator) is not str:
        # A string subclass can override rendering or comparison. Do not
        # retain it in a declaration used for equivalence checks.
        return result
    columns = tuple(_field(value) for value in operands)
    keys = tuple((_field(value), desc, nulls) for value, desc, nulls in order_by)
    if result.source_bindings or None in columns or any(key is None for key, _, _ in keys):
        return result
    return _attach(result, Measure(function.lower(), *columns, order_by=keys, separator=separator, **options))


def count_all(spelling="COUNT(*)"):
    from .query import ColumnExpression

    return _attach(ColumnExpression(spelling), Measure("count", None))


def filtered(result, measure, predicate):
    if measure is not None and not measure.name and not measure.filter_column:
        column = _field(predicate)
        if column is not None and not result.source_bindings:
            return _attach(result, replace(measure, filter_column=column))
    return result


def aliased(result, measure, name):
    if measure is not None and not measure.name:
        return _attach(result, replace(measure, name=name))
    return result


def _named_measure(item, alias):
    from . import query as q

    if not isinstance(item, q.ColumnExpression) or item._measure is None:
        return None
    measure = item._measure
    if alias is not None:
        if measure.name is not None:
            return None
        measure = replace(measure, name=alias)
    if measure.name is None or measure.name.lower() in q._RAW_SQL_FRAGMENT_BREAKOUT_KEYWORDS:
        return None
    return measure


def _operation(values, measures, sources=(), limits=None):
    from .query import WorkflowOperation

    operation = WorkflowOperation("aggregate", tuple(values), sources, resource_limits=limits)
    # A mixed SELECT list, implicit output names or shared calls belong to
    # the SQL binder as one unit, preserving naming and measure reuse.
    if not sources and None not in measures and len(set(measures)) == len(measures):
        deferred.attach(operation, tuple(measures))
    return operation


def count_operation():
    # The count action already checked relation admission. In particular, do
    # not serialize the whole parent a second time on the CLI transport.
    item = count_all().alias("count")
    return _operation((item.sql,), (item._measure,))


def aggregate(frame, expressions, named, *, check, grouped=None):
    """Normalize both DataFrame forms without discarding typed operands."""
    from . import query as q

    items = q._column_items(expressions) if expressions or named is None else ()
    values = [text for text, _ in items]
    measures = [_named_measure(item, None) for _, item in items]
    admitted = frame._can_pass_relation()
    target = [] if admitted else values.copy()
    for name, item in (named or {}).items():
        name = q._require_non_empty("aggregate name", name)
        text = q._require_non_empty("aggregate expression", item)
        alias = q._normalize_output_column_name(name)
        values.append(f"{text} AS {alias}")
        measures.append(_named_measure(item, alias))
        if not admitted:
            target.append(f"{name}={text}")
    if not values:
        raise ValueError("aggregate expressions must not be empty")
    if not admitted:
        return _unsupported(frame, grouped, named, ",".join(target), check)

    sources, limits = q._column_inputs(items, named)
    if grouped is not None:
        sources = (*grouped.source_bindings, *sources)
        limits = q.merge_resource_limits(grouped.resource_limits, limits)
    operation = _operation(values, measures, sources, limits)
    if grouped is None:
        return frame._append(operation)
    keys = q.WorkflowOperation("group_by", grouped.columns, grouping_clause=grouped.grouping_clause)
    return frame._append(keys, operation)


def _unsupported(frame, grouped, named, target, check):
    from . import query as q

    if grouped is None:
        kind = "aggregate" if named is None else "agg"
        if frame.source.source_format == "vortex":
            kind = "native-vortex-aggregate"
        return frame._unsupported_operation(kind, target, check=check)
    envelope = frame.client.workflow_unsupported_plan(
        "agg", grouped.operation_summary,
        f"group_by:{','.join(grouped.columns)};agg:{target}", check=check,
    )
    return q.UnsupportedWorkflowOperationReport(workflow=frame, operation="agg", envelope=envelope)


def group_keys(operation):
    from . import query as q

    if operation.kind == "aggregate":
        return ()
    if operation.grouping_clause is not None:
        return None
    for name in operation.values:
        keyword = name.lower()
        if (not q._plain_column_name(name) or keyword in q._RAW_SQL_FRAGMENT_BREAKOUT_KEYWORDS
                or keyword in {"all", "distinct", "exists"}):
            return None
    return operation.values


@dataclass(frozen=True, slots=True)
class GroupedLazyFrame:
    """Grouped lazy workflow handle for scoped aggregation and blockers."""

    workflow: _query.LazyFrame
    columns: tuple[str, ...]
    source_bindings: tuple[_query.WorkflowSource, ...] = ()
    resource_limits: ExecutionResourceLimits | None = None
    grouping_clause: str | None = None

    @property
    def operation_summary(self) -> str:
        """Return the grouped workflow summary."""

        return f"{self.workflow.operation_summary} -> group_by({self.grouping_clause or ','.join(self.columns)})"

    def agg(
        self,
        *expressions: object,
        check: bool = False,
        **named_expressions: object,
    ) -> "_query.LazyFrame | _query.UnsupportedWorkflowOperationReport":
        """Return a scoped grouped aggregate workflow when admitted."""

        return aggregate(self.workflow, expressions, named_expressions, check=check, grouped=self)

    def aggregate(
        self,
        *expressions: object,
        check: bool = False,
        **named_expressions: object,
    ) -> "_query.LazyFrame | _query.UnsupportedWorkflowOperationReport":
        """Alias for grouped `agg`."""

        return self.agg(*expressions, check=check, **named_expressions)

    def count(
        self,
        *,
        alias: object = "rows",
        check: bool = False,
    ) -> "_query.LazyFrame | _query.UnsupportedWorkflowOperationReport":
        """Return a grouped `count(*)` workflow using a familiar aggregation shortcut."""

        return self.agg(**{_query._normalize_output_column_name(alias): count_all("count(*)")}, check=check)
