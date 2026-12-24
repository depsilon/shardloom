# SPDX-License-Identifier: Apache-2.0
"""Inert SQL input declarations for the same lazy frame as file readers."""

from __future__ import annotations

import os
from dataclasses import field, replace
from typing import Mapping

from ._compat import dataclass
from ._workflow_io import SUPPORTED_SOURCE_FORMATS, _public_workflow_input_format, _source_format_for_sql_input_ref
from .client import ShardLoomClient
from .execution_resources import merge_resource_limits
from .query import LazyFrame, WorkflowSource, _require_non_empty, _source_configuration


@dataclass(frozen=True, slots=True)
class SqlRelation:
    """Immutable SQL syntax, typed values and named relation snapshots."""

    statement: str
    source_bindings: tuple["WorkflowSource", ...] = ()
    relations: tuple[tuple[str, "LazyFrame"], ...] = ()
    parameters: tuple[tuple[str, object], ...] = ()
    input_uri: str | None = None
    input_format: str | None = None
    # Only DataFrame set constructors attach a typed operation. Replacing
    # SQL text or operands discards it just like a replaced typed expression.
    _declaration: str | None = field(default=None, init=False, repr=False, compare=False)


def declare_sql(
    cls, statement, client, input_uri=None, input_format=None, source_bindings=(), *,
    relations=None, parameters=None, resources=None, resource_limits=None, session=None, catalog=None,
):
    """Bind a SQL declaration once and retain its session and catalog snapshot."""
    statement = _require_non_empty("SQL statement", statement)
    bound = ()
    if catalog is not None:
        if catalog._client is not client:
            raise ValueError("catalog belongs to another context")
        bound = tuple(catalog.bindings(relations).items())
    elif relations is not None:
        from ._catalog import normalize_relations
        bound = normalize_relations(relations, client)
    values = ()
    if parameters is not None:
        from ._catalog import normalize_parameters
        values = normalize_parameters(parameters)
    if (bound or values) and getattr(client, "transport", "subprocess") != "native":
        raise ValueError("named relations and typed parameters require the in-process native transport")
    sources = tuple(source_bindings)
    if input_uri is not None and input_format is not None:
        primary = WorkflowSource(input_format, input_uri)
        matching = tuple(source for source in sources if source.uri == input_uri)
        if any(_public_workflow_input_format(source) != input_format for source in matching):
            raise ValueError(f"conflicting format or schema declarations for source {input_uri!r}")
        if not matching:
            sources = (primary, *sources)
    frame = cls(
        WorkflowSource(
            "sql", "", relation=SqlRelation(statement, sources, bound, values, input_uri, input_format),
            _session=session,
        ),
        client, resources=resources, resource_limits=resource_limits,
    )
    if getattr(client, "transport", "subprocess") == "native":
        plan = client._native_backend_for().declaration(frame)
        if any(value.resource_limits is not None for _, value in bound):
            # Native binding accounts for lexical CTE scopes and source-free
            # relations. Only additional ceilings need this index list.
            used = frozenset(plan.bound_input_indices)
            limits = merge_resource_limits(
                frame.resource_limits,
                *(value.resource_limits for index, (_, value) in enumerate(bound) if index in used),
            )
            if limits != frame.resource_limits:
                # Resource inheritance changes the action grant only. Keep
                # the exact declaration used to discover the bound inputs.
                constrained = replace(frame, resource_limits=limits)
                object.__setattr__(constrained, "_native_plan", frame._native_plan)
                frame = constrained
    return frame


def sql_values(
    values_clause: object,
    *,
    client: ShardLoomClient | None = None,
    **client_config: object,
) -> LazyFrame:
    """Declare SQL VALUES for the shared native engine."""
    resolved_client, resources, resource_limits = _source_configuration(client, client_config, required=False)

    statement = _require_non_empty("SQL VALUES clause", values_clause)
    return LazyFrame.from_sql(
        statement=statement,
        client=resolved_client,
        resources=resources,
        resource_limits=resource_limits,
    )


def sql_literal_select(
    expression: object,
    *,
    client: ShardLoomClient | None = None,
    **client_config: object,
) -> LazyFrame:
    """Declare a source-free SQL projection for the shared native engine."""
    resolved_client, resources, resource_limits = _source_configuration(client, client_config, required=False)

    statement = _require_non_empty("SQL literal SELECT expression", expression)
    return LazyFrame.from_sql(
        statement=statement,
        client=resolved_client,
        resources=resources,
        resource_limits=resource_limits,
    )


def sql(
    statement: object,
    *,
    input: str | os.PathLike[str] | None = None,
    input_format: str | None = None,
    client: ShardLoomClient | None = None,
    parameters: Mapping[str, object] | None = None,
    relations: Mapping[str, LazyFrame] | None = None,
    **client_config: object,
) -> LazyFrame:
    """Create a scoped SQL workflow over currently admitted ShardLoom SQL paths."""
    return workflow_sql(
        statement, client, client_config, input=input, input_format=input_format,
        parameters=parameters, relations=relations,
    )


def workflow_sql(
    statement, client, client_config, *, input=None, input_format=None,
    parameters=None, relations=None, session=None, catalog=None,
):
    resolved_client, resources, resource_limits = _source_configuration(client, client_config, required=False)

    input_uri, normalized_input_format = _normalize_sql_workflow_input(
        input,
        input_format,
    )
    return declare_sql(
        LazyFrame, statement, session=session, catalog=catalog,
        client=resolved_client,
        input_uri=input_uri,
        input_format=normalized_input_format,
        parameters=parameters, relations=relations,
        resources=resources,
        resource_limits=resource_limits,
    )


def _normalize_sql_workflow_input(
    input_ref: str | os.PathLike[str] | None,
    input_format: str | None,
) -> tuple[str | None, str | None]:
    """Normalize optional input binding for SQL workflows."""

    if input_ref is None:
        if input_format is not None:
            raise ValueError("input_format requires input")
        return None, None
    input_uri = _require_non_empty("SQL input", os.fspath(input_ref))
    if input_format is None:
        inferred = _source_format_for_sql_input_ref(input_uri)
        if inferred is None:
            raise ValueError(
                "input_format is required when SQL input format cannot be inferred"
            )
        return input_uri, inferred
    normalized = input_format.strip().lower().replace("_", "-")
    admitted_formats = set(SUPPORTED_SOURCE_FORMATS) | {"jsonl", "ndjson"}
    if normalized not in admitted_formats:
        raise ValueError(
            f"input_format must be one of {tuple(sorted(admitted_formats))}; got {input_format!r}"
        )
    return input_uri, normalized
