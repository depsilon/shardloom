# SPDX-License-Identifier: Apache-2.0
"""Lower already declared source owners for the same Rust session.

The graph adapter retains live plan references. The mapping adapter also
needs a stable identity for its caller-owned plan cache. Neither reads files,
calls a producer, nor evaluates a request.
"""

from __future__ import annotations

from ._workflow_io import (
    _TABLE_SELECTORS, _prepare_vortex_schema_hints, _public_workflow_input_format, table_snapshot,
)


def _range_declaration(reference, memory):
    """Keep endpoints intact until the shared Rust declaration checks the range."""
    if set(memory) - {"kind", "column", "start", "end", "step", "inclusive"}:
        raise ValueError("unexpected field in range declaration")
    inclusive = memory.get("inclusive", False)
    if not isinstance(inclusive, bool):
        raise TypeError("range inclusive must be a bool")
    # A cached declaration must never treat a boolean as an integer endpoint.
    from .query import _require_range_int

    return (reference, memory["column"], _require_range_int("start", memory["start"]),
            _require_range_int("end", memory["end"]), _require_range_int("step", memory["step"]),
            inclusive)


class NativeInputs:
    """One set of ordered arguments for Session.plan and Session.sql."""

    __slots__ = ("files", "tables", "sources", "batches", "ranges", "declarations")

    def __init__(self, *, cache_key=False):
        self.files = []
        self.tables = []
        self.sources = []
        self.batches = []
        self.ranges = []
        self.declarations = [] if cache_key else None

    def arguments(self, **extra):
        return dict(files=self.files, tables=self.tables, sources=self.sources,
                    batches=self.batches, ranges=self.ranges, **extra)

    def file(self, reference, format_name, schema):
        from .client import _schema_command_arg

        if not isinstance(format_name, str):
            raise ValueError(f"source {reference!r} requires input_format")
        item = (reference, format_name, _schema_command_arg(schema))
        self.files.append(item)
        if self.declarations is not None:
            self.declarations.append(item)

    def table(self, reference, format_name, selection):
        snapshot = table_snapshot(format_name, selection)
        values = dict(snapshot)
        self.tables.append((reference, format_name, values.get("snapshot_id"),
                            values.get("version"), values.get("instant")))
        if self.declarations is not None:
            self.declarations.append((reference, format_name, snapshot))

    def native(self, reference, owner):
        self.sources.append((reference, owner))
        if self.declarations is not None:
            self.declarations.append((reference, "native", id(owner)))

    def memory(self, reference, memory, producer):
        if memory.get("kind") == "range":
            item = _range_declaration(reference, memory)
            self.ranges.append(item)
            if self.declarations is not None:
                self.declarations.append((reference, "range", item))
            return
        if memory.get("kind") != "batches":
            raise ValueError("native object input requires an owned native source")
        from ._native_backend import _native_fields

        streaming = memory.get("streaming", False)
        if not isinstance(streaming, bool):
            raise TypeError("streaming must be a bool")
        fields = _native_fields(producer._types)
        self.batches.append((reference, producer, fields, streaming))
        if self.declarations is not None:
            self.declarations.append((reference, "batches", id(producer), tuple(fields), streaming))


def graph_arguments(sources, binding_for, *, relations=()):
    """Owner conflicts were checked across the whole graph before binding."""
    args = NativeInputs()
    relations = list(relations)
    seen = set()
    for source in sources:
        ref = source.uri
        if ref in seen:
            continue
        seen.add(ref)
        if source._bound_frame is not None:
            relations.append((ref, binding_for(source._bound_frame).plan))
        elif source.native_input is not None:
            if source.memory_input:
                raise ValueError("a native source cannot also declare memory_input")
            args.native(ref, source.native_input)
        elif source.memory_input:
            args.memory(ref, dict(source.memory_input), source.batch_input)
        elif source.source_format in _TABLE_SELECTORS:
            args.table(ref, source.source_format, dict(source.table_snapshot))
        else:
            args.file(ref, _public_workflow_input_format(source), _prepare_vortex_schema_hints(source))
    return args.arguments(relations=relations)


def request_arguments(request):
    """Validate the external mapping before consulting its cached declaration."""
    bindings = dict(request.get("source_bindings") or {})
    reference = request.get("input_uri")
    if reference is not None:
        bindings.setdefault(str(reference), {
            "input_format": request.get("input_format"),
            "source_schema": request.get("source_schema"),
        })
    producers = request.get("input_batches") or {}
    if producers or any("memory_input" in b for b in bindings.values()):
        from ._batch_input import validate_inputs

        validate_inputs(bindings, producers)
    args = NativeInputs(cache_key=True)
    for ref, binding in bindings.items():
        format_name = binding.get("input_format")
        selection = binding.get("table_snapshot")
        if selection is not None and format_name not in _TABLE_SELECTORS:
            raise ValueError("table_snapshot requires an Iceberg, Delta, or Hudi source")
        owner = binding.get("native_input")
        if format_name in _TABLE_SELECTORS:
            if (binding.get("source_schema") is not None or binding.get("memory_input") is not None
                    or owner is not None):
                raise ValueError("table sources cannot declare source_schema or memory_input")
            args.table(ref, format_name, {} if selection is None else selection)
        elif owner is not None:
            if "memory_input" in binding:
                raise ValueError("a native source cannot also declare memory_input")
            args.native(ref, owner)
        elif "memory_input" in binding:
            args.memory(ref, binding["memory_input"], producers.get(ref))
        else:
            args.file(ref, format_name, binding.get("source_schema"))
    return args.arguments(), tuple(args.declarations)
