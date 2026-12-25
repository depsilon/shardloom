# SPDX-License-Identifier: Apache-2.0
"""Bind one declared file set or host table to one ordinary ShardLoom source."""

from __future__ import annotations

import hashlib
import inspect
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import tempfile
from typing import Any, Sequence

from ._compat import dataclass
from ._workflow_io import _LOCAL_FORMATS, _source_format_for_sql_input_ref
from .errors import ShardLoomError
from ._foundry_resources import JobResources
from .foundry import (
    BoundFoundryInput, FoundryBoundaryError, FoundryInputSpec,
    _resource_identity, _is_ignored_entry,
)


def _check_resolved_view(handle: Any) -> None:
    try:
        if getattr(handle, "provides_resolved_snapshot", False) is True:
            return
    except Exception as error:
        raise FoundryBoundaryError(
            "SL_FOUNDRY_RESOURCE_UNAVAILABLE", f"cannot confirm the managed file view: {error}",
        ) from None
    raise FoundryBoundaryError(
        "SL_FOUNDRY_RESOURCE_MISMATCH", "the host no longer attests a resolved file view"
    )


def _read_call(handle: Any, spec: FoundryInputSpec):
    # Choose a supported view before invoking any provider. Never retry a
    # failed read through a different handle or silently change its mode.
    choices = ("staged_path", "filesystem", "arrow")
    if spec.read_strategy != "auto":
        choices = (spec.read_strategy,)
    elif spec.resource_kind == "foundry_managed_iceberg":
        # Prefer the managed snapshot. A file-only adapter must already
        # expose the platform's resolved view, never a table storage root.
        choices = ("arrow", "staged_path", "filesystem")
    if (spec.resource_kind == "foundry_managed_iceberg"
            and getattr(handle, "provides_resolved_snapshot", False) is not True):
        choices = tuple(strategy for strategy in choices if strategy == "arrow")
    found = False
    for strategy in choices:
        name = "path" if strategy == "staged_path" else strategy
        method = getattr(handle, name, None)
        if not callable(method):
            continue
        found = True
        try:
            signature = inspect.signature(method)
        except (TypeError, ValueError):
            continue
        # A catch-all **kwargs can ignore its arguments. Require an actual
        # mode parameter for incremental views, including positional-only APIs.
        mode = signature.parameters.get("mode")
        if mode is None:
            if spec.read_mode != "current":
                continue
            args, kwargs = (), {}
        elif mode.kind == inspect.Parameter.POSITIONAL_ONLY:
            args, kwargs = (spec.read_mode,), {}
        elif mode.kind in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY):
            args, kwargs = (), {"mode": spec.read_mode}
        else:
            continue
        # A new incremental input can have no previous rows. Pass the
        # native declaration to an explicit Arrow schema parameter so the
        # provider can return a typed empty view without retrying the read.
        if strategy == "arrow" and spec.read_mode == "previous" and spec.schema is not None:
            parameter = signature.parameters.get("schema")
            if parameter is not None and parameter.kind in (
                inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY,
            ):
                import pyarrow as pa
                from ._input_schema import normalize_schema
                from ._result_schema import _arrow_field

                kwargs["schema"] = pa.schema([
                    _arrow_field(name, dtype, pa) for name, dtype in normalize_schema(spec.schema)
                ])
        try:
            bound = signature.bind(*args, **kwargs)
        except TypeError:
            continue
        if mode is not None and bound.arguments.get("mode") != spec.read_mode:
            continue
        return strategy, method(*args, **kwargs)
    if found:
        raise FoundryBoundaryError(
            "SL_FOUNDRY_UNSUPPORTED_READ_MODE",
            f"the declared input cannot supply the {spec.read_mode!r} view",
            suggested_next_step="Provide an incremental input with an explicit mode parameter.",
        )
    raise FoundryBoundaryError(
        "SL_FOUNDRY_UNSUPPORTED_HANDLE",
        f"no matching path(), filesystem() or arrow() for {spec.read_strategy!r}",
    )


def _check_file_view(parts: tuple[str, ...]) -> None:
    # Staging can erase the directory markers the native file inventory
    # relies on. Refuse them before excluding hidden files or flattening.
    if ("_delta_log" in parts or ".hoodie" in parts
            or any(parent == "metadata" and (
                name == "version-hint.text" or name.endswith(".metadata.json")
            ) for parent, name in zip(parts, parts[1:]))):
        raise FoundryBoundaryError(
            "SL_FOUNDRY_UNRESOLVED_TABLE",
            "raw table storage does not identify the live data files or deletes",
            suggested_next_step="Provide a resolved table snapshot through the declared handle.",
        )
    if any(set("*?[]").intersection(part) for part in parts):
        raise FoundryBoundaryError(
            "SL_FOUNDRY_INVALID_PATH", "a staged file name cannot be a glob pattern"
        )


def _relative_parts(name: str) -> tuple[str, ...]:
    if not isinstance(name, str):
        raise FoundryBoundaryError("SL_FOUNDRY_INVALID_PATH", "expected a text file name")
    path = PurePosixPath(name)
    if (path.is_absolute() or ".." in path.parts or "\\" in name or "\0" in name
            or ":" in name or name.rstrip("/") != path.as_posix()):
        raise FoundryBoundaryError(
            "SL_FOUNDRY_INVALID_PATH", "expected a relative path within the declared file set"
        )
    return path.parts


def filesystem_files(fs: Any) -> list[str]:
    if not callable(getattr(fs, "ls", None)):
        raise FoundryBoundaryError("SL_FOUNDRY_FILESYSTEM_UNSUPPORTED", "filesystem lacks ls()")
    names: set[str] = set()
    # The input handle already chose the transaction view. Listing that
    # filesystem has no independent transaction mode.
    for item in fs.ls():
        name = os.fspath(getattr(item, "path", item))
        parts = _relative_parts(name)
        _check_file_view(parts)
        if not parts or name.endswith("/") or any(map(_is_ignored_entry, parts)):
            continue
        if name in names:
            raise FoundryBoundaryError(
                "SL_FOUNDRY_DUPLICATE_FILE", "input filesystem listed a file more than once"
            )
        names.add(name)
    return sorted(names)


def _format_for(name: str) -> str | None:
    suffix = Path(name).suffix.lower()
    if suffix == ".vortex-manifest":
        return None
    adapter = _source_format_for_sql_input_ref(name)
    return "jsonl" if adapter == "ndjson" else adapter


def _select_files(names: list[str], fmt: str | None) -> tuple[str, list[str]]:
    by_format: dict[str, list[str]] = {}
    for name in names:
        adapter = _format_for(name)
        if adapter is None and fmt is None:
            raise FoundryBoundaryError(
                "SL_FOUNDRY_UNKNOWN_FORMAT", "cannot infer one format for every file in the declared input",
                suggested_next_step="Select the intended data files with input_format.",
            )
        if adapter is not None:
            by_format.setdefault(adapter, []).append(name)
    if fmt is None:
        if not by_format:
            raise FoundryBoundaryError(
                "SL_FOUNDRY_UNKNOWN_FORMAT", "no recognized data files in the declared input"
            )
        if len(by_format) > 1:
            raise FoundryBoundaryError(
                "SL_FOUNDRY_MIXED_FORMAT", "mixed file set requires an explicit input_format"
            )
        fmt = next(iter(by_format))
    if fmt not in by_format:
        raise FoundryBoundaryError(
            "SL_FOUNDRY_EMPTY_DATASET_FILES", f"no admitted {fmt} files in the declared input"
        )
    return fmt, by_format[fmt]


def _local_files(path: Path) -> tuple[list[str], bool]:
    files = []
    pending = [path]
    pristine = True
    # Directory entries already carry their file type on most local
    # filesystems. Inspect the name before filtering or following any link.
    while pending:
        directory = pending.pop()
        if directory.is_symlink():
            raise FoundryBoundaryError("SL_FOUNDRY_INVALID_PATH", "staged directory cannot be a symbolic link")
        with os.scandir(directory) as entries:
            for child in entries:
                _check_file_view((directory.name, child.name))
                if _is_ignored_entry(child.name):
                    pristine = False
                    continue
                if child.is_dir(follow_symlinks=False):
                    pristine = False
                    pending.append(Path(child.path))
                elif child.is_file(follow_symlinks=False):
                    files.append(Path(child.path).relative_to(path).as_posix())
                else:
                    raise FoundryBoundaryError(
                        "SL_FOUNDRY_INVALID_PATH", "staged input must be a regular file or directory without links"
                    )
    files.sort()
    return files, pristine


def _membership(files: list[str]) -> bytes:
    # Local file names cannot contain NUL. Order comes from _local_files.
    digest = hashlib.sha256()
    for name in files:
        digest.update(os.fsencode(name))
        digest.update(b"\0")
    return digest.digest()


@dataclass(frozen=True, slots=True)
class _ManifestView:
    root: Path
    input_format: str | None
    membership: bytes

    def verify(self) -> None:
        # The native manifest owns the listed files and their generations.
        # Only the host's selection rule can detect a new eligible member.
        try:
            names, _ = _local_files(self.root)
            _, files = _select_files(names, self.input_format)
            if _membership(files) == self.membership:
                return
        except (FoundryBoundaryError, OSError):
            pass
        raise FoundryBoundaryError(
            "SL_FOUNDRY_RESOURCE_MISMATCH", "the selected staged file set changed"
        )


def _bind_files(
    ctx: Any, spec: FoundryInputSpec, strategy: str, view: Any, scratch: Path, job: JobResources | None,
):
    path = Path(view) if strategy == "staged_path" else None
    pristine = False
    if path is not None:
        _check_file_view(path.parts)
        if path.is_symlink():
            raise FoundryBoundaryError("SL_FOUNDRY_INVALID_PATH", "staged input cannot be a symbolic link")
        if not path.exists():
            raise FoundryBoundaryError("SL_FOUNDRY_INPUT_MISSING", "staged input path does not exist")
        if path.is_file():
            fmt = spec.input_format or _format_for(path.name)
            if (path.suffix.lower() in {".manifest", ".vortex-manifest"}
                    or fmt == "vortex" and path.suffix.lower() == ".json"):
                raise FoundryBoundaryError(
                    "SL_FOUNDRY_INVALID_PATH", "a manifest can reference files outside the declared view"
                )
            if fmt is None:
                raise FoundryBoundaryError("SL_FOUNDRY_UNKNOWN_FORMAT", "pass an explicit input_format")
            return ctx.read(path, input_format=fmt, schema=spec.schema), fmt, 1, "staged_local_file"
        names, pristine = _local_files(path)
    else:
        names = filesystem_files(view)
    fmt, files = _select_files(names, spec.input_format)
    # Keep intact roots even for a single part. Mixed suffixes such as .ipc
    # and .arrow belong to the same native reader. For a filtered or nested
    # view, author a private manifest so the reader tracks the original
    # files, without changing their link count or copying their payloads.
    if path is not None and pristine and files == names and path.suffix.lower() != ".manifest":
        target = path
    elif path is not None:
        path = path.absolute()
        if job is not None:
            job.file_view_checks.append(_ManifestView(path, spec.input_format, _membership(files)).verify)
        paths = [os.fspath(path / name) for name in files]
        manifest = ({"paths": paths} if fmt == "vortex"
                    else {"version": 1, "format": fmt, "files": paths})
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=scratch, prefix="view-", suffix=".manifest", delete=False,
        ) as handle:
            json.dump(manifest, handle, ensure_ascii=False, separators=(",", ":"))
            target = Path(handle.name)
    else:
        ext = next(ext for ext, kind in _LOCAL_FORMATS.items() if kind == fmt)
        target = Path(tempfile.mkdtemp(dir=scratch, prefix=f"input-{spec.alias}-"))
        for i, name in enumerate(files):
            compression = Path(name).suffix.lower()
            suffix = ext + compression if compression in {".gz", ".zst", ".zstd"} else ext
            dst = target / f"part-{i:08d}{suffix}"
            with view.open(name, "rb") as source, dst.open("xb") as sink:
                shutil.copyfileobj(source, sink)
    boundary = ("filesystem_staged_logical_relation" if path is None
                else "staged_multi_file_logical_relation")
    return ctx.read(target, input_format=fmt, schema=spec.schema), fmt, len(files), boundary


def bind(
    ctx: Any, spec: FoundryInputSpec, scratch: Path, job: JobResources | None = None, *,
    expected: dict[str, Any] | None = None, mismatch_code: str = "SL_FOUNDRY_RESOURCE_MISMATCH",
) -> BoundFoundryInput:
    try:
        identity = _resource_identity(spec)
        if expected is not None and any(expected[k] != v for k, v in identity.items()):
            raise FoundryBoundaryError(mismatch_code, "input identity changed before binding")
        strategy, view = _read_call(spec.handle, spec)
        if strategy == "arrow":
            if job is not None:
                job.admit_table(view)
            frame = ctx.from_arrow_table(view, schema=spec.schema, check=True)
            fmt, count, boundary = "arrow", 1, "lightweight_input_arrow_full_view"
        else:
            if spec.resource_kind == "foundry_managed_iceberg":
                from functools import partial

                _check_resolved_view(spec.handle)
                if job is not None:
                    job.file_view_checks.append(partial(_check_resolved_view, spec.handle))
            frame, fmt, count, boundary = _bind_files(ctx, spec, strategy, view, scratch, job)
            if job is not None:
                job.retain_files(frame)
    except ShardLoomError:
        raise
    except PermissionError as error:
        raise FoundryBoundaryError(
            "SL_FOUNDRY_INPUT_ACCESS_DENIED", f"input access denied for {spec.alias!r}: {error}",
            suggested_next_step="Verify permissions on the declared input handle.", category="security",
        ) from None
    except Exception as error:
        raise FoundryBoundaryError(
            "SL_FOUNDRY_INPUT_ERROR", f"failed to bind {spec.alias!r}: {error}", category="execution",
        ) from None
    if _resource_identity(spec) != identity:
        raise FoundryBoundaryError(
            "SL_FOUNDRY_RESOURCE_MISMATCH", "the input transaction changed while acquiring the declared view"
        )
    return BoundFoundryInput(
        alias=spec.alias, frame=frame, resource_kind=spec.resource_kind,
        read_mode=spec.read_mode, read_strategy=strategy, input_format=fmt,
        physical_file_count=count, logical_relation_bound=True, materialization_boundary=boundary,
        **identity,
    )


def schema_digest(spec: FoundryInputSpec) -> str | None:
    if spec.schema is None:
        return None
    from ._foundry_checkpoint import _checksum
    from ._input_schema import normalize_schema, wire_schema

    # Match the native type declaration, including field order and nullability.
    return _checksum({"fields": wire_schema(normalize_schema(spec.schema))})


def _alias_schema(spec: FoundryInputSpec, strategy: str):
    if spec.schema is None:
        return None
    if strategy == "arrow":
        return schema_digest(spec)
    # File declarations preserve the exact text hints accepted by SQL.
    from .query import _normalize_schema

    return _normalize_schema(spec.schema)


def bind_relations(
    ctx: Any, inputs: Sequence[FoundryInputSpec], scratch: Path, job: JobResources,
) -> list[BoundFoundryInput]:
    """Reuse only the same host authorization, pinned generation and declaration within this job."""
    from dataclasses import replace

    if len(inputs) == 1:
        return [bind(ctx, inputs[0], scratch, job)]
    bound = []
    pinned: dict[tuple[Any, ...], tuple[str, dict[Any, BoundFoundryInput]]] = {}
    # Reject an unattested pin anywhere in the job before dispatching a
    # reader. Keep the initial identity across any preceding handle calls.
    identities = [_resource_identity(spec) for spec in inputs]
    for spec, identity in zip(inputs, identities):
        key = None
        # The end of a range cannot identify its beginning. For a previous
        # view the snapshot comes only from the host's previous_snapshot_id.
        pinned_view = bool(identity["transaction_rid"] or identity["snapshot_id"] is not None)
        if spec.read_mode == "added":
            pinned_view = pinned_view and bool(identity["start_transaction_rid"])
        elif spec.read_mode == "previous":
            pinned_view = identity["snapshot_id"] is not None or bool(identity["start_transaction_rid"])
        if identity["rid"] and identity["branch"] and pinned_view:
            key = (
                id(spec.handle), spec.resource_kind, spec.read_mode, spec.read_strategy, spec.input_format,
                identity["rid"], identity["branch"], identity["start_transaction_rid"],
                identity["transaction_rid"], identity["snapshot_id"],
            )
            if key in pinned:
                strategy, aliases = pinned[key]
                prior = aliases.get(_alias_schema(spec, strategy))
                if prior is not None:
                    if _resource_identity(spec) != identity:
                        raise FoundryBoundaryError("SL_FOUNDRY_RESOURCE_MISMATCH", "input changed before alias reuse")
                    bound.append(replace(prior, alias=spec.alias))
                    continue
        source = bind(ctx, spec, scratch, job, expected=identity)
        if key is not None:
            strategy, aliases = pinned.setdefault(key, (source.read_strategy, {}))
            if source.read_strategy != strategy:
                raise FoundryBoundaryError(
                    "SL_FOUNDRY_RESOURCE_MISMATCH", "the host changed how it supplies the pinned view"
                )
            aliases[_alias_schema(spec, strategy)] = source
        bound.append(source)
    return bound
