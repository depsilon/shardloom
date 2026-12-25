# SPDX-License-Identifier: Apache-2.0
"""Optional transformations on the shared lazy frame."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Iterable, Mapping, Sequence, cast

from ._compat import dataclass
from . import _deferred_expression as _deferred
from . import _workflow_reports as _reports
from .query import (
    ColumnExpression, GroupedLazyFrame, LazyFrame, PredicateExpression, Result,
    UnsupportedWorkflowOperationReport, _expression_inputs, _is_non_string_sequence,
    WorkflowOperation, _column_inputs, _column_items, _normalize_extra_kwargs,
    _normalize_output_column_name, _require_non_empty, _sql_computed_projection_expression,
    _sql_literal, _sql_text_looks_like_cast,
    _validate_positive_row_count, col,
)


def _normalize_named_projection_items(
    context: str,
    columns: Mapping[str, object] | Sequence[tuple[object, object]] | None,
    named_expressions: Mapping[str, object],
) -> tuple[tuple[str, object], ...]:
    """Normalize ordered alias/expression pairs for multi-column projection helpers."""

    raw_items: list[tuple[object, object]] = []
    if columns is not None:
        if isinstance(columns, Mapping):
            raw_items.extend(columns.items())
        elif _is_non_string_sequence(columns):
            for item in columns:
                if not _is_non_string_sequence(item) or len(item) != 2:
                    raise ValueError(
                        f"{context} sequence entries must be (name, expression) pairs"
                    )
                name, expression = item
                raw_items.append((name, expression))
        else:
            raise TypeError(
                f"{context} columns must be a mapping or sequence of (name, expression) pairs"
            )
    raw_items.extend(named_expressions.items())
    if not raw_items:
        raise ValueError(f"{context} expressions must not be empty")

    normalized: list[tuple[str, object]] = []
    seen: set[str] = set()
    for name, expression in raw_items:
        column_name = _normalize_output_column_name(name)
        if column_name in seen:
            raise ValueError(f"{context} output column names must be unique")
        seen.add(column_name)
        normalized.append((column_name, expression))
    return tuple(normalized)


def _grouping_frame(frame: LazyFrame, kind: str, units: tuple[object, ...], *, distinct: bool = False) -> GroupedLazyFrame:
    if not isinstance(distinct, bool):
        raise TypeError("distinct must be a Boolean")
    if kind == "GROUPING SETS" and not units:
        raise ValueError("grouping_sets requires at least one set; use [] for the total")
    keys: list[str] = []
    rendered: list[str] = []
    inputs = []
    for unit in units:
        values = (unit,) if isinstance(unit, (str, ColumnExpression)) else tuple(unit)
        items = _column_items(values) if values else ()
        inputs.extend(value for _, value in items)
        normalized = tuple(dict.fromkeys(text for text, _ in items))
        keys.extend(name for name in normalized if name not in keys)
        rendered.append("(" + ",".join(normalized) + ")" if kind == "GROUPING SETS" or len(normalized) != 1 else normalized[0])
    clause = ("DISTINCT " if distinct else "") + f"{kind}({','.join(rendered)})"
    return GroupedLazyFrame(frame, tuple(keys), *_expression_inputs(*inputs), clause)


def _normalize_temporal_grid_keys(by: object, time_column: str) -> tuple[str, ...]:
    if isinstance(by, str):
        raw_keys: tuple[object, ...] = (by,)
    elif by is None:
        raise TypeError("temporal grid partition keys must be a string or iterable of strings")
    else:
        try:
            raw_keys = tuple(cast(Iterable[object], by))
        except TypeError as exc:
            raise TypeError(
                "temporal grid partition keys must be a string or iterable of strings"
            ) from exc
    keys = tuple(_normalize_temporal_grid_column(key, "partition key") for key in raw_keys)
    if len(set(keys)) != len(keys):
        raise ValueError("temporal grid partition keys must be unique")
    if time_column in keys:
        raise ValueError("temporal grid partition keys must not include the time column")
    return keys


def _normalize_temporal_grid_column(value: object, name: str) -> str:
    if not isinstance(value, str):
        raise TypeError(f"temporal grid {name} must be a string identifier")
    return _normalize_output_column_name(value)


def _normalize_temporal_grid_int(
    name: str, value: object | None, *, required: bool = False,
) -> int | None:
    if value is None and not required:
        return None
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"temporal grid {name} requires signed 64-bit integer ticks")
    if not -(1 << 63) <= value <= (1 << 63) - 1:
        raise ValueError(f"temporal grid {name} must fit signed 64-bit ticks")
    return value


def _normalize_temporal_grid_unit(unit: object) -> str:
    if not isinstance(unit, str):
        raise TypeError("temporal grid unit must be a string literal")
    if unit not in {"s", "ms", "us", "ns", "calendar_days", "calendar_months"}:
        raise ValueError("temporal grid unit is not supported")
    return unit


def _normalize_temporal_grid_policies(
    month_end: object, ambiguity: object,
) -> tuple[str, str]:
    if not isinstance(month_end, str):
        raise TypeError("temporal month_end must be a string literal")
    if month_end not in {"reject", "clamp"}:
        raise ValueError("temporal month_end must be 'reject' or 'clamp'")
    if not isinstance(ambiguity, str):
        raise TypeError("temporal ambiguity must be a string literal")
    if ambiguity not in {"reject", "earlier", "later"}:
        raise ValueError("temporal ambiguity must be 'reject', 'earlier', or 'later'")
    return month_end, ambiguity


def _format_named_aggregate(name: object, expression: object) -> str:
    alias = _normalize_output_column_name(name)
    aggregate_expression = _require_non_empty("aggregate expression", expression)
    return f"{aggregate_expression} AS {alias}"


@dataclass(frozen=True, slots=True)
class WorkflowPlanTransform:
    """Caller-declared plan transform accepted by `LazyFrame.pipe(...)`.

    This is a plan-construction helper, not a data UDF. The callable receives a
    `LazyFrame` and must return a `LazyFrame`; terminal execution still goes
    through ShardLoom's normal no-fallback Vortex-prepared/native routes.
    """

    name: str
    function: object

    def apply(self, frame: "LazyFrame", *args: object, **kwargs: object) -> object:
        """Apply the caller-owned transform to a lazy ShardLoom plan."""

        result = self.function(frame, *args, **kwargs)  # type: ignore[misc]
        if isinstance(result, LazyFrame) and result.client is not frame.client:
            raise ValueError("plan transform returned a DataFrame from another context")
        return result


@dataclass(frozen=True, slots=True)
class WorkflowColumnTransform:
    """Caller-declared column transform accepted by scoped map/applymap/transform paths."""

    items: tuple[tuple[str, object], ...]


@dataclass(frozen=True, slots=True)
class WorkflowRowTransform:
    """Caller-declared row transform accepted by scoped map_rows paths."""

    items: tuple[tuple[str, object], ...]


def plan_transform(
    function: object | None = None,
    *,
    name: object | None = None,
) -> object:
    """Declare a workflow-level transform admitted by `LazyFrame.pipe(...)`.

    The wrapped callable runs only during lazy plan construction. It must
    return a `LazyFrame`; data execution remains inside ShardLoom's terminal
    Vortex-prepared/native routes.
    """

    if function is None:

        def decorator(candidate: object) -> WorkflowPlanTransform:
            return plan_transform(candidate, name=name)  # type: ignore[return-value]

        return decorator
    if not callable(function):
        raise TypeError("plan_transform requires a callable")
    default_name = getattr(function, "__name__", "plan_transform")
    transform_name = _normalize_plan_transform_name(
        default_name if name is None else name,
    )
    return WorkflowPlanTransform(transform_name, function)


def column_transform(
    columns: Mapping[str, object] | Sequence[tuple[object, object]] | None = None,
    **named_expressions: object,
) -> WorkflowColumnTransform:
    """Declare scoped column rewrites for `map`, `applymap`, or `transform`.

    The wrapper is declarative. It does not execute Python row/cell functions;
    terminal execution still lowers through ShardLoom's native/prepared routes.
    """

    return WorkflowColumnTransform(
        _normalize_named_projection_items(
            "column_transform",
            columns,
            named_expressions,
        )
    )


def row_transform(
    columns: Mapping[str, object] | Sequence[tuple[object, object]] | None = None,
    **named_expressions: object,
) -> WorkflowRowTransform:
    """Declare scoped row-shaped rewrites for `map_rows`.

    The wrapper is declarative and may reference columns through ShardLoom
    expressions. It does not execute Python row functions; terminal execution
    still lowers through native/prepared Vortex expression-project routes.
    """

    return WorkflowRowTransform(
        _normalize_named_projection_items(
            "row_transform",
            columns,
            named_expressions,
        )
    )


def _normalize_callable_transform_target(
    context: str,
    function: object,
    args: Sequence[object],
    kwargs: Mapping[str, object],
) -> str:
    parts = [f"callable={_stable_callable_name(function)}"]
    if args:
        parts.append(f"arg_count={len(args)}")
    parts.extend(_normalize_extra_kwargs(context, kwargs))
    return ";".join(parts)


def _normalize_plan_transform_name(value: object) -> str:
    text = _require_non_empty("plan transform name", value)
    if any(char in text for char in (";", "\n", "\r", "\t")):
        raise ValueError("plan transform name must be a compact label")
    return text


def _stable_callable_name(function: object) -> str:
    if isinstance(function, str):
        return _require_non_empty("callable expression", function)
    name = getattr(function, "__name__", None)
    if isinstance(name, str) and name.strip():
        return name.strip()
    type_name = type(function).__name__
    if type_name:
        return type_name
    return _require_non_empty("callable", function)


@dataclass(frozen=True, slots=True)
class RollingFrame:
    """Scoped source-order rolling builder for admitted native Vortex windows."""

    frame: "LazyFrame"
    window: int
    min_periods: int
    center: bool = False

    def _aggregate(
        self,
        aggregate: str,
        column: object,
        *,
        alias: object | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        from ._workflow_reshape import _normalize_rolling_aggregate_target, _vortex_rolling_window_payload
        target_ref = _normalize_rolling_aggregate_target(
            aggregate,
            column,
            alias=alias,
            kwargs=kwargs,
        )
        if kwargs:
            return self.frame._unsupported_operation(
                f"rolling-{aggregate}",
                target_ref,
                check=check,
            )
        payload = _vortex_rolling_window_payload(
            column,
            output_column=alias,
            window_size=self.window,
            min_periods=self.min_periods,
            aggregate=aggregate,
            center=self.center,
        )
        if payload is None:
            return self.frame._unsupported_operation(
                f"rolling-{aggregate}",
                target_ref,
                check=check,
            )
        return self.frame._append(WorkflowOperation("rolling_window", (payload,)))

    def sum(
        self,
        column: object,
        *,
        alias: object | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped source-order rolling sum over one numeric column."""

        return self._aggregate("sum", column, alias=alias, check=check, **kwargs)

    def mean(
        self,
        column: object,
        *,
        alias: object | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped source-order rolling mean over one numeric column."""

        return self._aggregate("mean", column, alias=alias, check=check, **kwargs)

    def count(
        self,
        column: object,
        *,
        alias: object | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped source-order rolling row count over one scalar column."""

        return self._aggregate("count", column, alias=alias, check=check, **kwargs)

    def min(
        self,
        column: object,
        *,
        alias: object | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped source-order rolling minimum over one numeric column."""

        return self._aggregate("min", column, alias=alias, check=check, **kwargs)

    def max(
        self,
        column: object,
        *,
        alias: object | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped source-order rolling maximum over one numeric column."""

        return self._aggregate("max", column, alias=alias, check=check, **kwargs)


class FrameTransforms:
    """Optional transformations on the shared lazy frame."""

    def with_column(
        self,
        name: str,
        expression: object,
        *,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped computed-column workflow when admitted."""

        from ._projection_expressions import _generated_literal_expression

        column_name = _normalize_output_column_name(name)
        expression_sources, expression_limits = _expression_inputs(expression)
        try:
            literal = (
                expression
                if isinstance(expression, (Decimal, bytes, bytearray, date))
                else _generated_literal_expression(expression)
            )
            expression_sql = "NULL" if literal is None else _sql_literal(literal)
        except (TypeError, ValueError):
            try:
                expression_sql = _sql_computed_projection_expression(expression)
            except (TypeError, ValueError):
                expression_text = _require_non_empty("column expression", expression)
                if self.source.source_format == "vortex" and _sql_text_looks_like_cast(
                    expression_text
                ):
                    return self._append(
                        WorkflowOperation("with_column", (column_name, expression_text), expression_sources, resource_limits=expression_limits)
                    )
                return self._unsupported_operation(
                    "with-column",
                    f"{column_name}={expression_text}",
                    check=check,
                )
        if self._can_pass_relation():
            operation = WorkflowOperation(
                "with_column", (column_name, expression_sql), expression_sources,
                resource_limits=expression_limits,
            )
            if (not expression_sources and isinstance(expression, (ColumnExpression, PredicateExpression))
                    and expression_sql == expression.sql):
                node = _deferred.alias(expression._declaration, column_name)
                if node is not None:
                    _deferred.attach(operation, (node,))
            return self._append(operation)
        return self._unsupported_operation(
            "with-column",
            f"{column_name}={expression_sql}",
            check=check,
        )

    def with_columns(
        self,
        columns: Mapping[str, object] | Sequence[tuple[object, object]] | None = None,
        *,
        check: bool = False,
        **named_expressions: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a workflow with multiple scoped computed columns.

        This is a convenience alias over repeated `with_column(...)` calls. It
        does not widen expression semantics or introduce another execution path.
        """

        items = _normalize_named_projection_items(
            "with_columns",
            columns,
            named_expressions,
        )
        workflow: LazyFrame | UnsupportedWorkflowOperationReport = self
        for name, expression in items:
            if isinstance(workflow, UnsupportedWorkflowOperationReport):
                return workflow
            workflow = workflow.with_column(name, expression, check=check)
        return workflow

    def assign(
        self,
        **named_expressions: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Alias for `with_columns(...)` using pandas-style naming."""

        return self.with_columns(**named_expressions)

    def grouping_sets(self, *sets: object, distinct: bool = False) -> "GroupedLazyFrame":
        """Group over explicit key sets; an empty tuple/list denotes the total.

        Example: frame.grouping_sets(["region", "currency"], ["region"], []).agg(...).
        Duplicate sets are retained unless distinct=True.
        """
        return _grouping_frame(self, "GROUPING SETS", sets, distinct=distinct)

    def rollup(self, *columns: object) -> "GroupedLazyFrame":
        """Group over key prefixes; a tuple/list of keys is one rollup unit."""
        return _grouping_frame(self, "ROLLUP", columns)

    def cube(self, *columns: object) -> "GroupedLazyFrame":
        """Group over key subsets; expansion is admitted by the native memory owner."""
        return _grouping_frame(self, "CUBE", columns)

    def rolling(
        self,
        window: object,
        *,
        min_periods: int | None = None,
        center: bool = False,
        check: bool = False,
        **kwargs: object,
    ) -> "RollingFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped source-order rolling builder when admitted."""
        from . import _workflow_reshape
        return _workflow_reshape.rolling(
            self, window, min_periods=min_periods, center=center, check=check, **kwargs,
        )

    def rename(
        self,
        columns: Mapping[str, object] | Sequence[tuple[object, object]] | None = None,
        *,
        check: bool = False,
        **named_columns: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Rename columns simultaneously, preserving all other input fields in order."""
        from . import _workflow_edits
        return _workflow_edits.rename(self, columns, check=check, **named_columns)

    def rename_columns(
        self,
        columns: Mapping[str, object] | Sequence[tuple[object, object]] | None = None,
        *,
        check: bool = False,
        **named_columns: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Alias for `rename(...)` using explicit column-transform naming."""

        return self.rename(columns, check=check, **named_columns)

    def drop(
        self,
        *labels: object,
        columns: object | None = None,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Exclude the specified columns from the immediate input."""
        from . import _workflow_edits
        return _workflow_edits.drop(self, *labels, columns=columns, check=check)

    def drop_columns(
        self,
        *columns: object,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Alias for `drop(...)` using explicit column-transform naming."""

        return self.drop(*columns, check=check)

    def dropna(
        self,
        *,
        subset: object | None = None,
        how: str = "any",
        axis: object | None = None,
        thresh: int | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped schema-declared non-null filter when admitted."""
        from . import _workflow_edits
        return _workflow_edits.dropna(
            self, subset=subset, how=how, axis=axis, thresh=thresh, check=check, **kwargs,
        )

    def astype(
        self,
        dtype: object,
        *,
        errors: str = "raise",
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped schema-declared cast projection when admitted."""
        from . import _workflow_edits
        return _workflow_edits.astype(self, dtype, errors=errors, check=check, **kwargs)

    def sample(
        self,
        n: int | None = None,
        fraction: float | None = None,
        seed: int | None = None,
        *,
        frac: float | None = None,
        random_state: int | None = None,
        weights: object | None = None,
        replace: bool = False,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped deterministic sample over admitted Vortex-backed rows."""
        from . import _workflow_sampling
        return _workflow_sampling.sample(
            self, n, fraction, seed, frac=frac, random_state=random_state, weights=weights, replace=replace,
            check=check,
        )

    def explode(
        self,
        *columns: object,
        ignore_index: bool = False,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped native Vortex list explode plan when explicitly shaped."""
        from . import _workflow_reshape
        return _workflow_reshape.explode(self, *columns, ignore_index=ignore_index, check=check)

    def merge(
        self,
        other: "LazyFrame | str",
        *,
        on: object | None = None,
        left_on: object | None = None,
        right_on: object | None = None,
        how: str = "inner",
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped explicit-key merge alias when admitted."""
        from . import _workflow_reshape
        return _workflow_reshape.merge(
            self, other, on=on, left_on=left_on, right_on=right_on, how=how, check=check, **kwargs,
        )

    def concat(
        self,
        others: "LazyFrame | str | Sequence[LazyFrame | str]",
        *,
        axis: int = 0,
        join: str = "outer",
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped row-wise concat over matching projected local-source branches."""
        from . import _workflow_reshape
        return _workflow_reshape.concat(self, others, axis=axis, join=join, check=check, **kwargs)

    def pivot(
        self,
        *,
        index: object | None = None,
        columns: object | None = None,
        values: object | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped native Vortex pivot plan when explicitly shaped."""
        from . import _workflow_reshape
        return _workflow_reshape.pivot(
            self, index=index, columns=columns, values=values, check=check, **kwargs,
        )

    def pivot_table(
        self,
        *,
        values: object | None = None,
        index: object | None = None,
        columns: object | None = None,
        aggfunc: object | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped native Vortex pivot-table plan when explicitly shaped."""
        from . import _workflow_reshape
        return _workflow_reshape.pivot_table(
            self, values=values, index=index, columns=columns, aggfunc=aggfunc, check=check, **kwargs,
        )

    def melt(
        self,
        *,
        id_vars: object | None = None,
        value_vars: object | None = None,
        var_name: object | None = None,
        value_name: object | None = None,
        ignore_index: bool = True,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Reshape explicit value columns or all non-id fields of the preceding stage."""
        from . import _workflow_reshape
        return _workflow_reshape.melt(
            self, id_vars=id_vars, value_vars=value_vars, var_name=var_name, value_name=value_name,
            ignore_index=ignore_index, check=check, **kwargs,
        )

    def duplicated(
        self,
        subset: object | None = None,
        *,
        keep: str | bool = "first",
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped row-duplicate mask for admitted Vortex-backed rows."""
        from . import _workflow_edits
        return _workflow_edits.duplicated(self, subset, keep=keep, check=check, **kwargs)

    def tail(
        self,
        limit: int = 20,
        *,
        check: bool = False,
    ) -> "LazyFrame":
        """Return a lazy source-order tail window over admitted Vortex-backed rows."""

        _validate_positive_row_count("tail limit", limit)
        return self._append(WorkflowOperation("tail", (str(limit),)))

    def describe(
        self,
        *columns: object,
        check: bool = False,
        **kwargs: object,
    ) -> (
        _reports.WorkflowProfileReport | UnsupportedWorkflowOperationReport
    ):
        """Return a metadata-first profile for admitted local/Vortex columns."""
        from . import _workflow_summary
        return _workflow_summary.describe(self, *columns, check=check, **kwargs)

    def nunique(
        self,
        *columns: object,
        dropna: bool = True,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped one-column count-distinct aggregate when admitted."""
        from . import _workflow_summary
        return _workflow_summary.nunique(self, *columns, dropna=dropna, check=check, **kwargs)

    def value_counts(
        self,
        *columns: object,
        sort: bool = True,
        dropna: bool = True,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped grouped `count(*)` workflow when admitted."""
        from . import _workflow_summary
        return _workflow_summary.value_counts(
            self, *columns, sort=sort, dropna=dropna, check=check, **kwargs,
        )

    def nlargest(
        self,
        n: int,
        columns: object,
        *,
        keep: str = "first",
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped descending top-N workflow when admitted."""
        from . import _workflow_summary
        return _workflow_summary.nlargest(self, n, columns, keep=keep, check=check)

    def nsmallest(
        self,
        n: int,
        columns: object,
        *,
        keep: str = "first",
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped ascending top-N workflow when admitted."""
        from . import _workflow_summary
        return _workflow_summary.nsmallest(self, n, columns, keep=keep, check=check)

    def fillna(
        self,
        value: object | None = None,
        *,
        axis: object | None = None,
        inplace: bool = False,
        method: object | None = None,
        limit: object | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a bounded schema-declared null-fill projection when admitted."""
        from . import _workflow_rewrites
        return _workflow_rewrites.fillna(
            self, value, axis=axis, inplace=inplace, method=method, limit=limit, check=check, **kwargs,
        )

    def fill_null(
        self,
        value: object | None = None,
        *,
        axis: object | None = None,
        inplace: bool = False,
        method: object | None = None,
        limit: object | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Alias for `fillna(...)` using expression-engine null terminology."""
        from . import _workflow_rewrites
        return _workflow_rewrites.fill_null(
            self, value, axis=axis, inplace=inplace, method=method, limit=limit, check=check, **kwargs,
        )

    def isna(
        self,
        *columns: object,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a bounded schema-declared `IS NULL` mask projection when admitted."""
        from . import _workflow_edits
        return _workflow_edits.isna(self, *columns, check=check)

    def isnull(
        self,
        *columns: object,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Alias for `isna(...)` using pandas-style naming."""

        return self.isna(*columns, check=check)

    def notna(
        self,
        *columns: object,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a bounded schema-declared `IS NOT NULL` mask projection when admitted."""
        from . import _workflow_edits
        return _workflow_edits.notna(self, *columns, check=check)

    def notnull(
        self,
        *columns: object,
        check: bool = False,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Alias for `notna(...)` using pandas-style naming."""

        return self.notna(*columns, check=check)

    def mask(
        self,
        cond: object,
        other: object | None = None,
        *,
        axis: object | None = None,
        inplace: bool = False,
        level: object | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped scalar conditional rewrite when the native route can admit it."""
        from . import _workflow_rewrites
        return _workflow_rewrites.mask(
            self, cond, other, axis=axis, inplace=inplace, level=level, check=check, **kwargs,
        )

    def replace(
        self,
        to_replace: object | None = None,
        value: object | None = None,
        *,
        regex: bool = False,
        inplace: bool = False,
        method: object | None = None,
        limit: object | None = None,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped scalar value rewrite when the native route can admit it."""
        from . import _workflow_rewrites
        return _workflow_rewrites.replace(
            self, to_replace, value, regex=regex, inplace=inplace, method=method, limit=limit, check=check,
            **kwargs,
        )

    def apply(
        self,
        function: object,
        *args: object,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped ShardLoom plan-transform apply when admitted."""

        if isinstance(function, WorkflowPlanTransform):
            result = function.apply(self, *args, **kwargs)
            if isinstance(result, LazyFrame):
                return result
            return self._unsupported_operation(
                "apply",
                f"plan_transform={function.name};return_type={type(result).__name__}",
                check=check,
            )
        target_ref = _normalize_callable_transform_target(
            "apply",
            function,
            args,
            kwargs,
        )
        return self._unsupported_operation("apply", target_ref, check=check)

    def pipe(
        self,
        function: object,
        *args: object,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped ShardLoom plan-transform pipe when admitted."""

        if isinstance(function, WorkflowPlanTransform):
            result = function.apply(self, *args, **kwargs)
            if isinstance(result, LazyFrame):
                return result
            return self._unsupported_operation(
                "pipe",
                f"plan_transform={function.name};return_type={type(result).__name__}",
                check=check,
            )
        target_ref = _normalize_callable_transform_target(
            "pipe",
            function,
            args,
            kwargs,
        )
        return self._unsupported_operation("pipe", target_ref, check=check)

    def transform(
        self,
        function: object,
        *args: object,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Apply an explicit plan transform or native column-expression mapping."""

        if isinstance(function, WorkflowPlanTransform):
            return self.pipe(function, *args, check=check, **kwargs)
        if isinstance(function, WorkflowColumnTransform) and not args and not kwargs:
            return self.with_columns(function.items, check=check)
        if not args and not kwargs and isinstance(function, Mapping):
            return self.with_columns(function, check=check)
        target_ref = _normalize_callable_transform_target(
            "transform",
            function,
            args,
            kwargs,
        )
        return self._unsupported_operation("transform", target_ref, check=check)

    def applymap(
        self,
        function: object,
        *args: object,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return scoped column transforms while blocking Python cell callables."""

        if isinstance(function, WorkflowColumnTransform) and not args and not kwargs:
            return self.with_columns(function.items, check=check)
        target_ref = _normalize_callable_transform_target(
            "applymap",
            function,
            args,
            kwargs,
        )
        return self._unsupported_operation("applymap", target_ref, check=check)

    def map(
        self,
        function: object,
        *args: object,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return scoped column transforms while blocking Python element callables."""

        if isinstance(function, WorkflowColumnTransform) and not args and not kwargs:
            return self.with_columns(function.items, check=check)
        target_ref = _normalize_callable_transform_target("map", function, args, kwargs)
        return self._unsupported_operation("map", target_ref, check=check)

    def map_rows(
        self,
        function: object,
        *args: object,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return scoped declarative row transforms while blocking Python row callables."""

        if isinstance(function, WorkflowRowTransform) and not args and not kwargs:
            return self.with_columns(function.items, check=check)
        target_ref = _normalize_callable_transform_target(
            "map_rows",
            function,
            args,
            kwargs,
        )
        return self._unsupported_operation("map-rows", target_ref, check=check)

    def eval(
        self,
        expr: object,
        *,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return a scoped expression-project assignment when admitted."""
        from . import _workflow_rewrites
        return _workflow_rewrites.eval(self, expr, check=check, **kwargs)

    def drop_duplicates(
        self,
        subset: object | None = None,
        *,
        keep: str | bool = "first",
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Return scoped retained rows after native Vortex row-key deduplication."""
        from . import _workflow_edits
        return _workflow_edits.drop_duplicates(self, subset, keep=keep, check=check, **kwargs)

    def unique(self) -> "LazyFrame":
        """Alias for `distinct()` using familiar DataFrame naming."""

        return self.distinct()

    def set_index(
        self,
        keys: object,
        *,
        drop: bool = True,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Attach scoped index-state metadata without changing encoded row data."""
        from . import _workflow_rewrites
        return _workflow_rewrites.set_index(self, keys, drop=drop, check=check, **kwargs)

    def reset_index(
        self,
        *,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Materialize an explicit source-order row number unless `drop=True` is requested."""
        from . import _workflow_rewrites
        return _workflow_rewrites.reset_index(self, check=check, **kwargs)

    def sort_index(
        self,
        *,
        ascending: bool = True,
        check: bool = False,
        **kwargs: object,
    ) -> "LazyFrame | UnsupportedWorkflowOperationReport":
        """Preserve source order when no explicit DataFrame index state exists."""
        from . import _workflow_rewrites
        return _workflow_rewrites.sort_index(self, ascending=ascending, check=check, **kwargs)

    def resample(
        self,
        time: object,
        every: int,
        unit: str,
        *,
        by: str | Iterable[str] = (),
        origin: int | None = None,
        month_end: str = "reject",
        ambiguity: str = "reject",
    ) -> "GroupedLazyFrame":
        """Group rows by a declared temporal bucket and optional partition keys.

        Bucket calculation and aggregation are performed by the native temporal
        and grouping owners when the workflow is executed.
        """

        time_column = _normalize_temporal_grid_column(time, "time")
        keys = _normalize_temporal_grid_keys(by, time_column)
        spacing = _normalize_temporal_grid_int("every", every, required=True)
        if spacing <= 0:
            raise ValueError("resample spacing must be a positive integer")
        normalized_unit = _normalize_temporal_grid_unit(unit)
        normalized_origin = _normalize_temporal_grid_int("origin", origin)
        normalized_month_end, normalized_ambiguity = _normalize_temporal_grid_policies(
            month_end, ambiguity,
        )
        bucket = col(time_column).temporal_bucket(
            spacing, normalized_unit, origin=normalized_origin,
            month_end=normalized_month_end, ambiguity=normalized_ambiguity,
        )
        bucketed = self.with_column(time_column, bucket)
        return bucketed.group_by(*keys, time_column)

    def gap_fill(
        self,
        time: object,
        every: int,
        unit: str,
        *,
        by: str | Iterable[str] = (),
        start: int | None = None,
        end: int | None = None,
        origin: int | None = None,
        month_end: str = "reject",
        ambiguity: str = "reject",
    ) -> "LazyFrame":
        """Declare native insertion of missing points on an aligned time grid.

        This records literal controls only; it does not inspect or load source
        rows. Bounds and origin are signed 64-bit ticks in the source domain.
        """

        time_column = _normalize_temporal_grid_column(time, "time")
        keys = _normalize_temporal_grid_keys(by, time_column)
        spacing = _normalize_temporal_grid_int("every", every, required=True)
        if spacing <= 0:
            raise ValueError("gap fill spacing must be a positive integer")
        normalized_unit = _normalize_temporal_grid_unit(unit)
        normalized_start = _normalize_temporal_grid_int("start", start)
        normalized_end = _normalize_temporal_grid_int("end", end)
        normalized_origin = _normalize_temporal_grid_int("origin", origin)
        normalized_month_end, normalized_ambiguity = _normalize_temporal_grid_policies(
            month_end, ambiguity,
        )
        return self._append(WorkflowOperation("gap_fill", (
            time_column,
            str(spacing),
            normalized_unit,
            ",".join(keys),
            "NULL" if normalized_start is None else str(normalized_start),
            "NULL" if normalized_end is None else str(normalized_end),
            "NULL" if normalized_origin is None else str(normalized_origin),
            normalized_month_end,
            normalized_ambiguity,
        )))

    def map_batches(self, function) -> "LazyFrame":
        """Apply a registered rowwise function at this exact plan position.

        Register with ``context.batch_functions.register``. The immutable handle
        captures typed, trusted code; no callback runs during plan construction.
        Functions receive a RecordBatch and cooperative invocation context, and
        must preserve row count/order. This requires the native transport.
        """
        from ._batch_function import BatchFunction
        if not isinstance(function, BatchFunction):
            raise TypeError("map_batches requires a registered BatchFunction handle")
        function._for_client(self.client)
        frame = self._append(WorkflowOperation("application_batch", (function.name, function.version), batch_function=function))
        self.client._native_backend_for().declaration(frame)
        return frame

    def observe(self, name: str, *expressions: object, **named_expressions: object) -> "LazyFrame":
        """Measure COUNT, COUNT(DISTINCT), SUM, MIN and MAX during the native action.

        The returned frame retains the same rows. Names must be unique across
        the action, and metrics become available on its completed Result.
        Scalar expressions inside aggregates use native type and null rules.
        Exact distinct counts retain charged membership until completion.
        """
        from ._catalog import identifier
        name = identifier(name, label="observation name")
        if getattr(self.client, "transport", "subprocess") != "native":
            raise ValueError("observations require the in-process native transport")
        items = _column_items(expressions) if expressions else ()
        values = [text for text, _ in items]
        values.extend(_format_named_aggregate(alias, expression) for alias, expression in named_expressions.items())
        if not values:
            raise ValueError("observation requires at least one aggregate")
        sources, limits = _column_inputs(items, named_expressions)
        if sources:
            raise ValueError("observation metrics cannot read another relation")
        frame = self._append(WorkflowOperation("observe", (name, *values),
            resource_limits=limits))
        self.client._native_backend_for().declaration(frame)
        return frame
