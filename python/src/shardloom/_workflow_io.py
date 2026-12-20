# SPDX-License-Identifier: Apache-2.0
"""Shared, inert source and output declarations for both workflow transports."""

from __future__ import annotations

import os
from pathlib import Path
from typing import TYPE_CHECKING, Iterable, Mapping

if TYPE_CHECKING:
    from .query import WorkflowSource


# A lazy JSON frame uses one reader. At the I/O boundary preserve the file's
# exact record framing. The local parser does not interpret '?' as a URL query.
_LOCAL_FORMATS = {
    ".csv": "csv", ".tsv": "tsv", ".json": "json", ".jsonl": "jsonl", ".ndjson": "ndjson",
    ".parquet": "parquet", ".arrow": "arrow-ipc", ".ipc": "arrow-ipc", ".feather": "arrow-ipc",
    ".avro": "avro", ".orc": "orc", ".vortex": "vortex", ".vtx": "vortex",
    ".vortex-manifest": "vortex",
}
_TEXT = frozenset(("csv", "tsv", "json", "jsonl", "ndjson"))
_TABLE_SELECTORS = {"iceberg": "snapshot_id", "delta": "version", "hudi": "instant"}
SUPPORTED_SOURCE_FORMATS = ("vortex", "csv", "tsv", "json", "jsonl", "parquet", "arrow-ipc",
                            "avro", "orc", *_TABLE_SELECTORS)


def table_snapshot(format_name, selection):
    """Validate one explicit snapshot without inspecting a table or its schema."""
    if format_name not in _TABLE_SELECTORS:
        raise ValueError("table_snapshot requires an Iceberg, Delta, or Hudi source")
    if not isinstance(selection, Mapping):
        raise TypeError("table_snapshot must be a mapping")
    if set(selection).difference(_TABLE_SELECTORS.values()):
        raise ValueError("table_snapshot contains unknown selectors")
    expected = _TABLE_SELECTORS[format_name]
    if any(value is not None and name != expected for name, value in selection.items()):
        raise ValueError(f"{format_name} sources accept only {expected}= as a snapshot selector")
    selected = selection.get(expected)
    if selected is None:
        return ()
    if expected == "instant":
        if not isinstance(selected, str):
            raise TypeError("instant must be a string")
        if not selected or len(selected) > 32 or not selected.isascii() or not selected.isdigit():
            raise ValueError("instant must contain 1 to 32 ASCII digits")
    else:
        if isinstance(selected, bool) or not isinstance(selected, int):
            raise TypeError(f"{expected} must be an integer")
        if expected == "snapshot_id" and not -(1 << 63) <= selected < 1 << 63:
            raise ValueError("snapshot_id must fit in a signed 64-bit integer")
        if expected == "version" and not 0 <= selected < 1 << 64:
            raise ValueError("version must fit in an unsigned 64-bit integer")
    return ((expected, selected),)


def _remote(uri: str) -> bool:
    return "://" in uri or uri.startswith(("s3:", "gs:", "abfs:", "abfss:"))


def _adapter(value: str, *, local_only: bool) -> str | None:
    path = value.strip().lower()
    remote = _remote(path)
    if local_only and remote:
        return None
    suffix = Path(path).suffix
    if not remote and suffix in {".gz", ".zst", ".zstd"}:
        inner = _LOCAL_FORMATS.get(Path(path[:-len(suffix)]).suffix)
        return inner if inner in _TEXT else None
    return _LOCAL_FORMATS.get(suffix)


def _lazy_format(adapter: str | None) -> str | None:
    return "json" if adapter in {"jsonl", "ndjson"} else adapter


def _source_kind_from_path(uri: str | os.PathLike[str]) -> str:
    kind = _lazy_format(_adapter(os.fspath(uri), local_only=False))
    if kind is None:
        raise ValueError(
            f"ShardLoom cannot infer a local source adapter for {uri!s}; "
            f"admitted local source extensions are {', '.join(_LOCAL_FORMATS)}"
        )
    return kind


def _source_format_for_sql_input_ref(value: str) -> str | None:
    return _adapter(value, local_only=True)


def _source_format_for_local_source_ref(value: str) -> str | None:
    """Infer a compatibility reader. Native Vortex has its own admission."""
    kind = _source_format_for_sql_input_ref(value)
    return None if kind == "vortex" else _lazy_format(kind)


def _is_local_vortex_source_ref(value: str) -> bool:
    return _source_format_for_sql_input_ref(value) == "vortex"


def _embedded_vortex_input_uri(statement: str) -> str | None:
    from ._sql_ast import extract_source_refs

    refs = tuple(dict.fromkeys(extract_source_refs(statement)))
    return refs[0] if len(refs) == 1 and _is_local_vortex_source_ref(refs[0]) else None


def _is_declared_local_source(source: WorkflowSource) -> bool:
    return (source.source_format != "vortex" and source.source_format in SUPPORTED_SOURCE_FORMATS
            and not _remote(source.uri.strip().lower()))


def _public_workflow_input_format(source: WorkflowSource) -> str | None:
    if source.relation is not None:
        return None
    if source.source_format == "json":
        framing = _adapter(source.uri, local_only=False)
        if framing in {"jsonl", "ndjson"}:
            return framing
    return source.source_format


def _prepare_vortex_schema_hints(source: WorkflowSource) -> tuple[tuple[str, str], ...] | None:
    """Only text readers accept hints. Embedded file schemas stay authoritative."""
    if source.source_format in _TEXT:
        return source.schema or None
    return None


def input_columns(source: WorkflowSource) -> tuple[str, ...] | None:
    """Hints never authorize narrowing a file. A resident source fixes its fields."""
    if source.source_format == "memory" and source.schema:
        return tuple(name for name, _ in source.schema)
    return None


def _public_workflow_default_execution_policy(source: WorkflowSource) -> str:
    return "native_vortex" if source.source_format == "vortex" else "vortex_middle"


def unique_sources(sources: Iterable[WorkflowSource]) -> tuple[WorkflowSource, ...]:
    """Validate every owner before admission, without building CLI payloads."""
    seen = {}
    for source in sources:
        prior = seen.setdefault(source.uri, source)
        if prior is source:
            continue
        if prior.batch_input is not source.batch_input:
            raise ValueError("conflicting batch providers for the same source")
        if (prior._bound_frame is not source._bound_frame
                or prior.native_input is not source.native_input
                or prior.memory_input != source.memory_input
                or prior.table_snapshot != source.table_snapshot
                or _public_workflow_input_format(prior) != _public_workflow_input_format(source)
                or _prepare_vortex_schema_hints(prior) != _prepare_vortex_schema_hints(source)):
            raise ValueError(f"conflicting format or schema declarations for source {source.uri!r}")
    return tuple(seen.values())


def _workflow_source_bindings(
    sources: Iterable[WorkflowSource], *, batches: dict[str, object] | None = None,
) -> dict[str, dict[str, object]]:
    """Serialize validated declarations only for the process transport."""
    bindings = {}
    for source in unique_sources(sources):
        if source._bound_frame is not None:
            continue
        binding: dict[str, object] = {"input_format": _public_workflow_input_format(source)}
        if source.source_format in _TABLE_SELECTORS:
            binding["table_snapshot"] = dict(source.table_snapshot)
        if source.native_input is not None:
            binding["native_input"] = source.native_input
        elif source.memory_input:
            binding["memory_input"] = dict(source.memory_input)
        elif schema := _prepare_vortex_schema_hints(source):
            binding["source_schema"] = schema
        if batches is not None and source.batch_input is not None:
            batches[source.uri] = source.batch_input
        bindings[source.uri] = binding
    return bindings


def _normalize_optional_quarantine_output_format(
    target_uri: str | os.PathLike[str] | None, output_format: str | None,
) -> str | None:
    if output_format is not None:
        return _normalize_local_output_format(output_format)
    if target_uri is None:
        return None
    suffix = Path(target_uri).suffix.lower()
    if suffix in {".csv", ".parquet", ".arrow", ".ipc", ".feather", ".avro", ".orc", ".vortex", ".vtx"}:
        return _LOCAL_FORMATS[suffix]
    return "jsonl"


def _normalize_local_output_format(value: str) -> str:
    normalized = value.strip().lower()
    if normalized in {"json", "json-array"}:
        return "json"
    if normalized in {"jsonl", "json-lines", "ndjson", "inline-jsonl"}:
        return "jsonl"
    if normalized == "csv":
        return "csv"
    if normalized == "parquet":
        return "parquet"
    if normalized in {"arrow", "arrow-ipc", "arrow_ipc", "ipc", "feather"}:
        return "arrow-ipc"
    if normalized == "avro":
        return "avro"
    if normalized == "orc":
        return "orc"
    if normalized in {"vortex", "vtx"}:
        return "vortex"
    raise ValueError(
        "scoped local writes currently support local JSON arrays, JSONL, CSV, and feature-gated "
        "Parquet/Arrow IPC/Avro/ORC/Vortex only"
    )


def _public_write_request_for_format(output_format: str) -> str:
    normalized = _normalize_local_output_format(output_format)
    return {
        "json": "write_json",
        "jsonl": "write_jsonl",
        "csv": "write_csv",
        "parquet": "write_parquet",
        "arrow-ipc": "write_arrow_ipc",
        "avro": "write_avro",
        "orc": "write_orc",
        "vortex": "write_vortex",
    }[normalized]
