# SPDX-License-Identifier: Apache-2.0
"""Optional transformations on the shared lazy frame."""

from __future__ import annotations

from typing import Iterable, Mapping, Sequence

from . import _workflow_reports as _reports
from .query import (
    GroupedLazyFrame, LazyFrame, Result, UnsupportedWorkflowOperationReport,
    WorkflowColumnTransform, WorkflowOperation, WorkflowPlanTransform, WorkflowRowTransform,
    _format_named_aggregate, _normalize_callable_transform_target, _normalize_columns,
    _normalize_temporal_grid_column, _normalize_temporal_grid_int, _normalize_temporal_grid_keys,
    _normalize_temporal_grid_policies, _normalize_temporal_grid_unit, _predicate_limits,
    _predicate_sources, _validate_positive_row_count, col,
)


class FrameTransforms:
    """Optional transformations on the shared lazy frame."""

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
        """Measure COUNT, SUM, MIN and MAX here during the eventual native action.

        The returned frame retains the same rows. Names must be unique across
        the action, and metrics become available on its completed Result.
        Scalar expressions inside aggregates use native type and null rules.
        """
        from ._connected import identifier
        name = identifier(name, label="observation name")
        if getattr(self.client, "transport", "subprocess") != "native":
            raise ValueError("observations require the in-process native transport")
        values = list(_normalize_columns(expressions)) if expressions else []
        values.extend(_format_named_aggregate(alias, expression) for alias, expression in named_expressions.items())
        if not values:
            raise ValueError("observation requires at least one aggregate")
        if _predicate_sources(expressions, named_expressions):
            raise ValueError("observation metrics cannot read another relation")
        frame = self._append(WorkflowOperation("observe", (name, *values),
            resource_limits=_predicate_limits(expressions, named_expressions)))
        self.client._native_backend_for().declaration(frame)
        return frame
