# SPDX-License-Identifier: Apache-2.0
"""Set declarations sharing the ordinary SQL relation and resource limits."""

from __future__ import annotations

from . import _deferred_expression as _deferred
from . import _workflow_reports as _reports
from .execution_resources import merge_resource_limits
from .query import LazyFrame, WorkflowSource, _is_sql_identifier


_SET_OPERATORS = {
    "union-all": ("UNION ALL", "union_all"),
    "union": ("UNION", "union_distinct"),
    "intersect": ("INTERSECT", "intersect"),
    "except": ("EXCEPT", "except"),
}


class FrameSets:
    __slots__ = ()

    def union(
        self,
        other: "LazyFrame",
        *,
        check: bool = False,
    ) -> "LazyFrame | _reports.UnsupportedWorkflowOperationReport":
        """Return a scoped SQL `UNION` workflow over two local-source plans."""

        return self._union(other, union_all=False, check=check)

    def union_all(
        self,
        other: "LazyFrame",
        *,
        check: bool = False,
    ) -> "LazyFrame | _reports.UnsupportedWorkflowOperationReport":
        """Return a scoped SQL `UNION ALL` workflow over two local-source plans."""

        return self._union(other, union_all=True, check=check)

    def intersect(
        self,
        other: "LazyFrame",
        *,
        check: bool = False,
    ) -> "LazyFrame | _reports.UnsupportedWorkflowOperationReport":
        """Return a scoped SQL `INTERSECT` workflow over two local-source plans."""

        return self._set_operation(
            other,
            operation="intersect",
            check=check,
        )

    def except_(
        self,
        other: "LazyFrame",
        *,
        check: bool = False,
    ) -> "LazyFrame | _reports.UnsupportedWorkflowOperationReport":
        """Return a scoped SQL `EXCEPT` workflow over two local-source plans."""

        return self.except_rows(other, check=check)

    def except_rows(
        self,
        other: "LazyFrame",
        *,
        check: bool = False,
    ) -> "LazyFrame | _reports.UnsupportedWorkflowOperationReport":
        """Return a scoped SQL `EXCEPT` workflow over two local-source plans."""

        return self._set_operation(
            other,
            operation="except",
            check=check,
        )

    def subtract(
        self,
        other: "LazyFrame",
        *,
        check: bool = False,
    ) -> "LazyFrame | _reports.UnsupportedWorkflowOperationReport":
        """Alias for `except_rows(...)` using familiar DataFrame naming."""

        return self.except_rows(other, check=check)

    def _union(
        self,
        other: "LazyFrame",
        *,
        union_all: bool,
        check: bool,
    ) -> "LazyFrame | _reports.UnsupportedWorkflowOperationReport":
        operation = "union-all" if union_all else "union"
        return self._set_operation(other, operation=operation, check=check)

    def _set_operation(
        self,
        other: "LazyFrame",
        *,
        operation: str,
        check: bool,
    ) -> "LazyFrame | _reports.UnsupportedWorkflowOperationReport":
        if isinstance(other, LazyFrame):
            keyword, kind = _SET_OPERATORS[operation]
            if getattr(self.client, "transport", "subprocess") == "native":
                if other.client is not self.client:
                    raise ValueError("relation belongs to another context; use the same execution owner")
                self.client._ensure_open()
                # Both operands participate, so their ceilings are already
                # known. Only user SQL needs lexical binding to identify them.
                relation = _deferred.SqlRelation(
                    f"SELECT * FROM __sl_left {keyword} SELECT * FROM __sl_right",
                    relations=(("__sl_left", self), ("__sl_right", other)),
                )
                source = WorkflowSource(
                    "sql", "", relation=_deferred.attach(relation, kind), _session=self.source._session,
                )
                return LazyFrame(
                    source, self.client, resources=self.resources, resource_limits=merge_resource_limits(self.resource_limits, other.resource_limits),
                )
            from ._relational_sql import render_frame

            left = render_frame(self, set_side="left")
            right = render_frame(other, set_side="right")
            if left is not None and right is not None:
                from ._sql_sources import declare_sql

                return declare_sql(
                    LazyFrame, f"{left} {keyword} {right}", self.client,
                    source_bindings=(*self._declared_sources(), *other._declared_sources()),
                    resources=self.resources, session=self.source._session,
                    resource_limits=merge_resource_limits(self.resource_limits, other.resource_limits),
                )
            target = f"{self.operation_summary};{other.operation_summary}"
        else:
            target = str(other)
        return self._unsupported_operation(operation, target, check=check)

    def _explicit_set_operation_projection_columns(self) -> tuple[str, ...] | None:
        projection: tuple[str, ...] | None = None
        for operation in self.operations:
            if operation.kind == "filter":
                continue
            if operation.kind == "select" and projection is None:
                if any(not _is_sql_identifier(column) for column in operation.values):
                    return None
                projection = operation.values
                continue
            return None
        return projection
