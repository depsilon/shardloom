# SPDX-License-Identifier: Apache-2.0
"""Output format and fanout declarations shared by both workflow transports."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Mapping, Sequence

from ._workflow_io import _LOCAL_FORMATS
from .client import CommandPart, FanoutOutputs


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


def _iter_fanout_outputs(
    fanout_outputs: FanoutOutputs | None,
) -> tuple[tuple[str, str], ...]:
    if fanout_outputs is None:
        return ()
    if isinstance(fanout_outputs, Mapping):
        items = fanout_outputs.items()
    else:
        items = fanout_outputs
    normalized: list[tuple[str, str]] = []
    for item in items:
        fanout_format, fanout_path = item
        normalized.append((str(fanout_format), str(fanout_path)))
    return tuple(normalized)


def _normalize_fanout_outputs(
    outputs: Mapping[str, CommandPart] | Sequence[tuple[str, CommandPart]],
) -> tuple[tuple[str, CommandPart], ...]:
    from .query import _is_non_string_sequence, _require_non_empty

    if isinstance(outputs, Mapping):
        items = outputs.items()
    elif _is_non_string_sequence(outputs):
        items = outputs
    else:
        raise TypeError("fanout outputs must be a mapping or sequence of (format, path) pairs")

    normalized: list[tuple[str, CommandPart]] = []
    for item in items:
        if not _is_non_string_sequence(item) or len(item) != 2:
            raise ValueError("fanout outputs must contain (format, path) pairs")
        output_format, output_path = item
        if not isinstance(output_format, str):
            raise TypeError("fanout output format names must be strings")
        if not isinstance(output_path, (str, os.PathLike)):
            raise TypeError("fanout output paths must be strings or path-like objects")
        normalized.append(
            (
                _normalize_local_output_format(output_format),
                _require_non_empty("fanout output path", output_path),
            )
        )
    if not normalized:
        raise ValueError("fanout outputs must not be empty")
    return tuple(normalized)
