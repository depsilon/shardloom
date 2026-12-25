# SPDX-License-Identifier: Apache-2.0
"""Join declarations over the existing lazy frame and native relation bindings."""

from __future__ import annotations

from typing import Sequence

from . import _workflow_reports as _reports
from .execution_resources import merge_resource_limits
from .query import (
    LazyFrame, WorkflowOperation, _expression_inputs, _is_local_vortex_source_ref,
    _normalize_columns, _normalize_output_column_name, _predicate_sql, _require_non_empty,
    _source_format_for_local_source_ref, _workflow_target_summary,
)


def _join_key_names(value: object) -> str:
    return ",".join(_normalize_output_column_name(name) for name in _normalize_columns((value,)))


def _normalize_join_how(value: object) -> str:
    normalized = _require_non_empty("join how", value).lower().replace("-", "_")
    aliases = {
        "inner": "inner",
        "inner_equi": "inner",
        "left": "left",
        "left_outer": "left",
        "right": "right",
        "right_outer": "right",
        "full": "full",
        "full_outer": "full",
        "outer": "full",
        "semi": "semi",
        "left_semi": "semi",
        "anti": "anti",
        "left_anti": "anti",
        "cross": "cross",
    }
    try:
        return aliases[normalized]
    except KeyError as exc:
        raise ValueError(
            "join how must be one of inner, left, right, full, semi, anti, or cross"
        ) from exc


def _normalize_join_condition(value: object) -> str:
    condition = _predicate_sql(value)
    if ";" in condition:
        raise ValueError("join condition cannot contain statement separators")
    return condition


def _sql_join_keyword(how: str) -> str:
    return {
        "inner": "INNER JOIN",
        "left": "LEFT JOIN",
        "right": "RIGHT JOIN",
        "full": "FULL JOIN",
        "semi": "LEFT SEMI JOIN",
        "anti": "LEFT ANTI JOIN",
        "cross": "CROSS JOIN",
    }[how]


class FrameJoins:
    __slots__ = ()

    def join_asof(
        self,
        other: "LazyFrame",
        *,
        on: str | None = None,
        left_on: str | None = None,
        right_on: str | None = None,
        by: str | Sequence[str] | None = None,
        left_by: str | Sequence[str] | None = None,
        right_by: str | Sequence[str] | None = None,
        strategy: str = "backward",
        tolerance: int | None = None,
        allow_exact_matches: bool = True,
        right_valid_from: str | None = None,
    ) -> "LazyFrame":
        """Match one right row per left row, preserving left order.

        Inputs may be unsorted. ``by`` keys use ordinary SQL NULL semantics.
        Tolerance is inclusive in ordering-key ticks (date32 days, date64
        milliseconds, otherwise the type's unit). Temporal metadata must agree.
        Backward chooses the last equal right key; forward the first. Nearest
        prefers backward on a distance tie. On backward lookups, an optional
        ``right_valid_from`` must be present and at or before the left time.
        Output names use ``f.`` and ``d.``
        for the left and right fields, as in :meth:`join`.
        """
        if not isinstance(other, LazyFrame):
            raise TypeError("join_asof() requires another LazyFrame")
        if other.client is not self.client:
            raise ValueError("joined relation belongs to another context")
        if on is not None:
            if left_on is not None or right_on is not None:
                raise ValueError("join_asof() accepts on= or left_on=/right_on=")
            left_on = right_on = on
        if left_on is None or right_on is None:
            raise ValueError("join_asof() requires on= or both left_on= and right_on=")
        left_key = _normalize_output_column_name(left_on)
        right_key = _normalize_output_column_name(right_on)
        if by is not None:
            if left_by is not None or right_by is not None:
                raise ValueError("join_asof() accepts by= or left_by=/right_by=")
            left_by = right_by = by
        def keys(value: str | Sequence[str] | None) -> tuple[str, ...]:
            return () if value is None else tuple(
                _normalize_output_column_name(name) for name in _normalize_columns((value,))
            )
        left_keys, right_keys = keys(left_by), keys(right_by)
        if len(left_keys) != len(right_keys):
            raise ValueError("join_asof() requires equally many left and right partition keys")
        if strategy not in {"backward", "forward", "nearest"}:
            raise ValueError("as-of strategy must be backward, forward or nearest")
        if right_valid_from is not None:
            if strategy != "backward":
                raise ValueError("right_valid_from requires backward as-of matching")
            right_valid_from = _normalize_output_column_name(right_valid_from)
        if type(allow_exact_matches) is not bool:
            raise TypeError("allow_exact_matches must be a bool")
        if tolerance is not None and (type(tolerance) is not int or not 0 <= tolerance <= (1 << 64) - 1):
            raise ValueError("as-of tolerance must be a nonnegative uint64 number of ordering-key ticks")
        right_statement = other._join_reference()
        if right_statement is None or not self._can_pass_relation():
            raise ValueError("join_asof() requires two admitted native relations")
        sources, limits = self._join_inputs(other)
        return self._append(WorkflowOperation(
            "join_asof",
            (other.source.uri, left_key, right_key, ",".join(left_keys), ",".join(right_keys),
             strategy, "" if tolerance is None else str(tolerance), "true" if allow_exact_matches else "false",
             right_valid_from or ""),
            source_bindings=sources, right_statement=right_statement,
            resource_limits=limits, right_frame=other,
        ))

    def join(
        self,
        other: "LazyFrame | str",
        *,
        on: str | Sequence[str] | None = None,
        condition: object | None = None,
        how: str = "inner",
        check: bool = False,
    ) -> "LazyFrame | _reports.UnsupportedWorkflowOperationReport":
        """Return a scoped local-source join workflow when admitted."""

        normalized_how = _normalize_join_how(how)
        if on is not None and condition is not None:
            raise ValueError("join() accepts either on= equi keys or condition=, not both")
        normalized_condition = (
            None if condition is None else _normalize_join_condition(condition)
        )
        if normalized_how == "cross" and normalized_condition is not None:
            raise ValueError("cross joins do not accept condition=; use filter() after join()")
        columns = "" if on is None else _join_key_names(on)
        joined = self._joined_frame(other, columns, normalized_how, normalized_condition, condition)
        if joined is not None:
            return joined
        right_summary = _workflow_target_summary(other)
        target = f"{normalized_how}:{columns}:{normalized_condition or ''}:{right_summary}"
        right_vortex = (
            other.source.source_format == "vortex" if isinstance(other, LazyFrame)
            else _is_local_vortex_source_ref(right_summary)
        )
        if self.source.source_format == "vortex" or right_vortex:
            return self._unsupported_operation("native-vortex-join", target, check=check)
        return self._unsupported_operation("join", target, check=check)

    def _join_inputs(self, other, condition=None):
        # The native binder already holds the right frame. Only the
        # condition can require another source name for the same frame.
        if getattr(self.client, "transport", None) == "native":
            sources, limits = _expression_inputs(condition)
            if isinstance(other, LazyFrame):
                limits = merge_resource_limits(other.resource_limits, limits)
            return sources, limits
        return _expression_inputs(other, condition)

    def _join_reference(self) -> str | None:
        # The native binder retains the frame. Never expand its stages here.
        if getattr(self.client, "transport", None) == "native":
            return f"SELECT * FROM {self._bound_relation_source().uri}"
        return self._relation_statement()

    def _joined_frame(
        self,
        other: "LazyFrame | str",
        columns: str,
        how: str,
        predicate: str | None = None,
        condition: object | None = None,
    ) -> "LazyFrame | None":
        right_statement = None
        if isinstance(other, LazyFrame):
            if other.client is not self.client:
                raise ValueError("joined relation belongs to another context")
            right_uri = other.source.uri
            rendered = other._join_reference()
            if rendered is None:
                return None
            if (other.operations or other.source.relation is not None
                    or getattr(self.client, "transport", None) == "native"):
                right_statement = rendered
        else:
            right_uri = _require_non_empty("join right source", other)
            if not (_source_format_for_local_source_ref(right_uri) or _is_local_vortex_source_ref(right_uri)):
                return None
        if not (columns or predicate is not None or how == "cross") or not self._can_pass_relation():
            return None
        sources, limits = self._join_inputs(other, condition)
        return self._append(WorkflowOperation(
            "join", (right_uri, columns, columns, how, "f", "d", predicate or ""),
            source_bindings=sources,
            right_statement=right_statement,
            resource_limits=limits,
            right_frame=other if isinstance(other, LazyFrame) else None,
        ))
