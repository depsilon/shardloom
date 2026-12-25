"""Ordered lazy stages rendered as derived relations in the native SQL frontend."""

from __future__ import annotations

from typing import TYPE_CHECKING
from dataclasses import dataclass

from ._workflow_io import _is_declared_local_source, input_columns
from ._workflow_stages import output_columns, projected_names, projection, stage_groups, unary_request

if TYPE_CHECKING:
    from .query import LazyFrame, WorkflowOperation


# A single SELECT is possible only when stage order already follows SQL
# evaluation order. Computed replacements and repeated stages need a boundary.
_CLAUSE_ORDER = {
    "join": 0, "filter": 1, "group_by": 2, "aggregate": 3, "having": 4,
    "window": 5, "select": 6, "distinct": 7, "sort": 8, "limit": 9,
}


def _one_select(operations: tuple[WorkflowOperation, ...]) -> bool:
    previous = -1
    kinds = set()
    for operation in operations:
        position = _CLAUSE_ORDER.get(operation.kind, -1)
        if position <= previous or operation.grouping_clause or operation.right_statement:
            return False
        previous = position
        kinds.add(operation.kind)
    if {"select", "aggregate"} <= kinds:
        return False
    if "window" in kinds and kinds.intersection(("select", "aggregate", "join")):
        return False
    return "join" not in kinds or bool(kinds.intersection(("select", "aggregate")))


@dataclass(frozen=True)
class RenderedStages:
    statement: str
    columns: tuple[str, ...] | None


def frame_stages(frame: LazyFrame) -> RenderedStages | None:
    # Deferred import keeps the public dataclasses in query.py as the sole owners.
    from . import query as q

    if not (_is_declared_local_source(frame.source) or frame.source.source_format in {"vortex", "memory"}):
        return None
    return _render_stages(
        f"SELECT * FROM {q._quote_sql_local_source_path(frame.source.uri)}",
        frame.operations,
        input_columns(frame.source),
    )


def render_frame(frame: LazyFrame, *, set_side: str | None = None) -> str | None:
    """Describe a complete relation. Keep branch order and limits inside a set input."""
    from . import query as q

    relation = frame.source.relation
    if relation is not None:
        result = _render_stages(relation.statement, frame.operations)
    elif ((_is_declared_local_source(frame.source) or frame.source.source_format == "vortex")
          and _one_select(frame.operations)):
        source = q._quote_sql_local_source_path(frame.source.uri)
        result = _select(source, frame.operations, None)
        if not any(op.kind in {"sort", "limit"} for op in frame.operations):
            set_side = None
    else:
        result = frame_stages(frame)
    if result is None:
        return None
    if set_side is not None:
        return f"SELECT * FROM ({result.statement}) AS _sl_set_{set_side}"
    return result.statement


def _right_source(operation: WorkflowOperation, bound_right: str | None) -> str:
    if bound_right is not None:
        return bound_right
    if operation.right_statement is not None:
        return f"({operation.right_statement})"
    from .query import _quote_sql_local_source_path
    return _quote_sql_local_source_path(operation.values[0])


def _asof_source(source: str, right_source: str, values: tuple[str, ...]) -> str | None:
    _, left_key, right_key, left_by, right_by, strategy, tolerance, exact, valid_from = values
    if strategy == "nearest":
        match = f"NEAREST(f.{left_key},d.{right_key},{exact.upper()})"
    else:
        comparison = ">" if strategy == "backward" else "<"
        if exact == "true":
            comparison += "="
        match = f"f.{left_key} {comparison} d.{right_key}"
    partitions = ""
    if left_by:
        partitions = " ON " + " AND ".join(
            f"f.{left} = d.{right}" for left, right in zip(left_by.split(","), right_by.split(","))
        )
    start = f" VALID_FROM d.{valid_from}" if valid_from else ""
    bound = f" TOLERANCE {tolerance}" if tolerance else ""
    return (f"{source} AS f ASOF LEFT JOIN {right_source} AS d "
            f"MATCH_CONDITION ({match}){start}{partitions}{bound}")


def _joined_source(source: str, operation: WorkflowOperation, bound_right: str | None) -> str | None:
    from . import query as q

    values = operation.values
    if operation.kind == "join_asof":
        if len(values) != 9:
            return None
        # Preserve the derived inputs used for as-of key resolution.
        right = f"(SELECT * FROM {bound_right})" if bound_right else _right_source(operation, None)
        return _asof_source(source, right, values)
    if len(values) not in (6, 7):
        return None
    _, left_keys, right_keys, how, left_alias, right_alias = values[:6]
    condition = values[6] if len(values) == 7 else ""
    if how == "cross":
        if left_keys or right_keys or condition:
            return None
        on = ""
    elif condition:
        if left_keys or right_keys:
            return None
        on = f" ON {condition}"
    else:
        left, right_columns = left_keys.split(","), right_keys.split(",")
        if len(left) != len(right_columns) or not all((*left, *right_columns)):
            return None
        on = " ON " + " AND ".join(
            f"{left_alias}.{l} = {right_alias}.{r}"
            for l, r in zip(left, right_columns)
        )
    right_source = _right_source(operation, bound_right)
    return f"{source} AS {left_alias} {q._sql_join_keyword(how)} {right_source} AS {right_alias}{on}"


def _select(
    source: str, operations: tuple[WorkflowOperation, ...], columns: tuple[str, ...] | None,
    *, bound_right: str | None = None,
) -> RenderedStages | None:
    """Render one ordered SELECT, whether flat, nested or over a bound relation."""
    from . import query as q

    items = ("*",)
    distinct = False
    predicate = grouping = having = order = limit = ""
    group_by = group_clause = None
    aggregate = False
    for operation in operations:
        kind, values = operation.kind, operation.values
        if kind in {"select", "aggregate", "group_by", "window", "with_column"} and any(
            not q._sql_fragment_admitted_for_local_source_statement(
                "relational expression", value,
                allowed_keywords=("order by",) if kind == "window" else (),
            ) for value in (values[1:] if kind == "with_column" else values)
        ):
            return None
        projected = projection(operation, columns, group_by or ())
        if projected is not None:
            items = projected
        if kind in {"join", "join_asof"}:
            joined = _joined_source(source, operation, bound_right)
            if joined is None:
                return None
            source, columns = joined, None
        elif kind == "filter":
            predicate = f" WHERE {values[0]}"
        elif kind == "group_by":
            group_by, group_clause = values, operation.grouping_clause
        elif kind == "aggregate":
            aggregate = True
            if group_clause is not None:
                grouping = f" GROUP BY {group_clause}"
            elif group_by:
                grouping = f" GROUP BY {','.join(group_by)}"
        elif kind == "having":
            if not aggregate:
                return None
            having = f" HAVING {values[0]}"
        elif projected is not None:
            continue
        elif kind == "distinct":
            distinct = True
        elif kind == "sort":
            direction, keys, nulls = q._parse_sort_operation_values(values)
            if any(not q._sql_fragment_admitted_for_local_source_statement("ORDER BY column", key)
                   for key in keys):
                return None
            order = q._format_order_by_clause(keys, direction, nulls)
        elif kind == "limit":
            parts = q._limit_operation_parts(values)
            if parts is None:
                return None
            count, offset = parts
            limit = f" LIMIT {count}" + (f" OFFSET {offset}" if offset != "0" else "")
        else:
            return None
    if group_by is not None and not aggregate:
        return None
    keyword = "SELECT DISTINCT" if distinct else "SELECT"
    statement = (f"{keyword} {','.join(items)} FROM {source}"
                 f"{predicate}{grouping}{having}{order}{limit}")
    return RenderedStages(statement, projected_names(items, columns))


def _render_stages(
    statement: str, operations: tuple[WorkflowOperation, ...],
    columns: tuple[str, ...] | None = None,
) -> RenderedStages | None:
    rendered = RenderedStages(statement.strip().removesuffix(";").strip(), columns)
    for index, group in stage_groups(operations):
        rendered = _render_group(rendered.statement, group, rendered.columns, index)
        if rendered is None:
            return None
    return rendered


def _render_group(
    statement: str, group: tuple[WorkflowOperation, ...], columns: tuple[str, ...] | None,
    index: int, *, bound_source: str | None = None, bound_right: str | None = None,
) -> RenderedStages | None:
    from . import query as q

    operation = group[0]
    kind, values = operation.kind, operation.values
    if kind in {"set_index", "observe"}:
        return RenderedStages(statement, columns)  # Metadata stays in the bound plan.
    if kind == "application_batch":
        # SQL cannot serialize caller-owned code. Never silently omit it.
        statement = "SELECT * FROM APPLICATION_BATCH_LOCAL_HANDLE_REQUIRED()"
        columns = output_columns(operation, columns)
        return RenderedStages(statement, columns)
    if ((kind in _CLAUSE_ORDER and kind != "distinct") or kind in {"with_column", "join_asof"}
            or (kind == "expression_project" and operation.projection_sql is not None)):
        # A bound source already owns its scope. A join supplies its own aliases.
        if kind in {"join", "join_asof"}:
            source = bound_source if bound_source and kind == "join" else f"({statement})"
            if len(group) > 1:
                # The DataFrame join publishes all visible fields before a
                # consumer can trim them. Keep that scope for validation of
                # discarded Vortex values and for ordering probe filters.
                joined = _joined_source(source, operation, bound_right)
                if joined is None:
                    return None
                # Keep the published side qualifiers for ordinary joins.
                # ASOF requires an explicit derived-table alias.
                alias = f" AS _sl_stage_{index}" if kind == "join_asof" else ""
                source = f"(SELECT * FROM {joined}){alias}"
                return _select(source, group[1:], None)
        elif bound_source and kind in {"aggregate", "group_by", "select", "expression_project"}:
            source = bound_source
        else:
            source = f"({statement}) AS _sl_stage_{index}"
        return _select(source, group, columns, bound_right=bound_right)
    elif request := unary_request(operation):
        argument = (request.options if kind == "tail" else q._sql_string_literal(request.options))
        if request.keep is not None:
            argument += f", {q._sql_string_literal(request.keep)}"
        columns = output_columns(operation, columns)
        statement = f"SELECT * FROM {request.function}(({statement}), {argument}) AS _sl_stage_{index}"
    elif kind == "gap_fill":
        if len(values) != 9:
            return None
        from . import _frame_transforms as transforms

        time, every, unit, by, start, end, origin, month_end, ambiguity = values
        try:
            time = transforms._normalize_temporal_grid_column(time, "time")
            spacing = int(every)
            if str(spacing) != every or not 0 < spacing <= (1 << 63) - 1:
                return None
            if transforms._normalize_temporal_grid_unit(unit) != unit:
                return None
            keys = tuple(by.split(",")) if by else ()
            if transforms._normalize_temporal_grid_keys(keys, time) != keys:
                return None
            if transforms._normalize_temporal_grid_policies(month_end, ambiguity) != (
                month_end, ambiguity,
            ):
                return None
            bounds: list[str] = []
            for bound in (start, end, origin):
                if bound == "NULL":
                    bounds.append("NULL")
                    continue
                ticks = int(bound)
                if str(ticks) != bound or not -(1 << 63) <= ticks <= (1 << 63) - 1:
                    return None
                bounds.append(str(ticks))
        except (TypeError, ValueError):
            return None
        argument = ", ".join((
            q._sql_string_literal(time),
            str(spacing),
            q._sql_string_literal(unit),
            q._sql_string_function_literal(
                "gap fill partition keys", by, allow_empty=True,
            ),
            *bounds,
            q._sql_string_literal(month_end),
            q._sql_string_literal(ambiguity),
        ))
        statement = f"SELECT * FROM GAP_FILL(({statement}), {argument}) AS _sl_stage_{index}"
    else:
        return None
    return RenderedStages(statement, columns)
