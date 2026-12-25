# SPDX-License-Identifier: Apache-2.0
"""Translate one completed native result to the declared transactional output."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from contextlib import ExitStack, nullcontext
import errno
import inspect
import os
from pathlib import Path
import shutil
import tempfile
import time
from typing import Any

from ._compat import dataclass
from .errors import ShardLoomError
from ._foundry_resources import JobResources
from .foundry import (
    FoundryBoundaryError, FoundryOutputSpec, FoundryPublishedOutput,
    _resource_identity, _FORMAT_EXTENSIONS,
)


def _next_part_index(existing_names: Iterable[str], ext: str) -> int:
    max_idx = -1
    for name in existing_names:
        base = Path(name).name
        stem = base[: -len(ext)] if base.endswith(ext) else Path(base).stem
        if stem.startswith("part-"):
            suffix = stem[5:]
            if suffix.isdigit():
                max_idx = max(max_idx, int(suffix))
    return max_idx + 1


@dataclass(frozen=True, slots=True)
class _LocalPart:
    path: Path
    installed: os.stat_result
    parent: os.stat_result
    exclusive: bool

    def unchanged(self) -> bool:
        try:
            directory = self.path.parent.lstat()
            if not os.path.samestat(directory, self.parent):
                return False
            current = self.path.lstat()
        except (FileNotFoundError, NotADirectoryError):
            return False
        return (
            os.path.samestat(current, self.installed)
            and current.st_size == self.installed.st_size
            and current.st_mtime_ns == self.installed.st_mtime_ns
            and current.st_ctime_ns == self.installed.st_ctime_ns
        )

    def verify(self) -> None:
        if self.unchanged() and (
            not self.exclusive or all(entry == self.path for entry in self.path.parent.iterdir())
        ):
            return
        raise FoundryBoundaryError(
            "SL_FOUNDRY_PUBLICATION_FAILED", "staged Parquet output changed before the host commit"
        )

    def withdraw(self) -> None:
        if self.unchanged():
            self.path.unlink(missing_ok=True)


def _publish_part(
    source: Path, target: Path, owners: ExitStack, *, exclusive: bool,
) -> _LocalPart:
    """Install complete bytes without replacing any existing host file."""
    def install(prepared: Path):
        # Pin the inode through host acknowledgement, including after the
        # temporary name on a separate staging volume has been removed.
        owner = owners.enter_context(prepared.open("rb")) if os.name == "posix" else None
        os.link(prepared, target)
        return owner

    target.parent.mkdir(parents=True, exist_ok=True)
    parent = target.parent.lstat()
    if target.parent.is_symlink():
        raise FoundryBoundaryError("SL_FOUNDRY_INVALID_PATH", "output directory cannot be a symbolic link")
    try:
        try:
            owner = install(source)
        except OSError as error:
            if error.errno != errno.EXDEV:
                raise
            with tempfile.TemporaryDirectory(dir=target.parent, prefix=".publish-") as temp:
                local = Path(temp) / "part"
                shutil.copyfile(source, local)
                owner = install(local)
    except FileExistsError:
        raise FoundryBoundaryError(
            "SL_FOUNDRY_FILE_EXISTS", "host transaction needs a new output path"
        ) from None
    # Removing the temporary hard link can update ctime.
    installed = os.fstat(owner.fileno()) if owner is not None else target.lstat()
    return _LocalPart(target, installed, parent, exclusive)


def _acknowledge(result: Any) -> None:
    if result is False:
        raise FoundryBoundaryError(
            "SL_FOUNDRY_PUBLICATION_FAILED", "host declined the requested output operation"
        )


def _dataset_part(directory: Path, spec: FoundryOutputSpec, *, fresh: bool) -> Path:
    ext = _FORMAT_EXTENSIONS[spec.output_format]
    if directory.is_symlink():
        raise FoundryBoundaryError("SL_FOUNDRY_INVALID_PATH", "output directory cannot be a symbolic link")
    directory.mkdir(parents=True, exist_ok=True)
    existing = {entry.name for entry in directory.iterdir()}
    if fresh and existing:
        raise FoundryBoundaryError(
            "SL_FOUNDRY_STAGED_OUTPUT_INVALID", "the host upload folder must be empty before writing"
        )
    idx = _next_part_index(existing, ext) if spec.write_mode == "append" else 0
    target = directory / (spec.target_filename or f"part-{idx:05d}{ext}")
    if spec.write_mode != "append" and existing.difference({target.name}):
        raise FoundryBoundaryError(
            "SL_FOUNDRY_STAGED_OUTPUT_INVALID",
            "replacing a multi-file dataset requires a fresh transaction directory",
        )
    return target


def _write_parquet(
    handle: Any, spec: FoundryOutputSpec, file: Path, owners: ExitStack, check_bindings: Callable[[], None],
) -> _LocalPart | None:
    write = getattr(handle, "write_table_from_path", None)
    if not callable(write) and getattr(handle, "accepts_staged_path", False):
        write = handle.write_table
    if callable(write):
        check_bindings()
        _acknowledge(write(file))
        return None

    # LightweightOutput exposes a path property. The host must receive the
    # directory once, after all Parquet bytes and metadata are complete.
    upload = getattr(handle, "path_for_write_table", None)
    if upload is None:
        raise FoundryBoundaryError(
            "SL_FOUNDRY_UNSUPPORTED_OUTPUT_HANDLE", "the host did not supply a Parquet destination"
        )
    if not callable(upload):
        write = getattr(handle, "write_table", None)
        if not callable(write):
            raise FoundryBoundaryError(
                "SL_FOUNDRY_UNSUPPORTED_OUTPUT_HANDLE", "path_for_write_table requires write_table(path)"
            )
        directory = Path(upload)
        check_bindings()
        part = _dataset_part(directory, spec, fresh=True)
        installed = _publish_part(file, part, owners, exclusive=True)
        try:
            _acknowledge(write(upload))
        except BaseException:
            installed.withdraw()
            raise
        return installed

    # Local adapters may instead lend the writer a transaction scope.
    target = upload()
    installed = None
    try:
        with target if hasattr(target, "__enter__") else nullcontext(target) as dest:
            path = Path(dest)
            check_bindings()
            directory = path.suffix.lower() != ".parquet" or path.is_dir()
            if directory:
                path = _dataset_part(path, spec, fresh=False)
            elif spec.target_filename is not None and spec.target_filename != path.name:
                raise FoundryBoundaryError(
                    "SL_FOUNDRY_INVALID_PATH", "fixed host path conflicts with the declared filename"
                )
            installed = _publish_part(
                file, path, owners, exclusive=directory and spec.write_mode != "append",
            )
    except BaseException:
        if installed is not None:
            installed.withdraw()
        raise
    if installed is None:
        raise FoundryBoundaryError("SL_FOUNDRY_PUBLICATION_FAILED", "transaction did not stage a file")
    return installed


def _write_vortex(
    handle: Any, spec: FoundryOutputSpec, file: Path, check_bindings: Callable[[], None],
) -> None:
    write = getattr(handle, "write_vortex_file", None)
    if callable(write):
        check_bindings()
        _acknowledge(write(file))
        return
    filesystem = getattr(handle, "filesystem", None)
    if not callable(filesystem):
        raise FoundryBoundaryError(
            "SL_FOUNDRY_UNSUPPORTED_OUTPUT_HANDLE", "Vortex requires a governed file output"
        )
    from ._foundry_inputs import filesystem_files

    fs = filesystem()
    name = spec.target_filename or "part-00000.vortex"
    if spec.write_mode == "append":
        names = filesystem_files(fs)
        if spec.target_filename is None:
            name = f"part-{_next_part_index(names, '.vortex'):05d}.vortex"
        if name in names:
            raise FoundryBoundaryError("SL_FOUNDRY_FILE_EXISTS", "append would replace a Vortex file")
    elif filesystem_files(fs):
        raise FoundryBoundaryError(
            "SL_FOUNDRY_STAGED_OUTPUT_INVALID", "Vortex replacement requires a fresh transaction filesystem"
        )
    # A filesystem handle must be scoped to this output transaction. The
    # host discards the transaction on failure. Never assume an existing
    # committed namespace or a shared bucket is safe to overwrite.
    check_bindings()
    with file.open("rb") as src, fs.open(name, "wb") as dest:
        check_bindings()
        for chunk in iter(lambda: src.read(1024 * 1024), b""):
            written = dest.write(chunk)
            if written is not None and written != len(chunk):
                raise OSError("short write to transaction filesystem")


def _validate_result(result: Any, *, file: Path | None) -> int:
    rows = getattr(result, "output_row_count", None)
    if (type(rows) is not int or rows < 0 or result.status != "success"
            or result.fallback_attempted or result.envelope.fallback.allowed
            or result.external_engine_invoked):
        raise FoundryBoundaryError(
            "SL_FOUNDRY_STAGED_OUTPUT_INVALID", "native execution did not certify a complete result",
            category="execution",
        )
    if file is not None and (
        not file.is_file() or file.is_symlink() or not file.stat().st_size
        or not result.output_path or file.resolve() != Path(result.output_path).resolve()
        or _FORMAT_EXTENSIONS.get(result.output_format) != file.suffix.lower()
        or result.rows_written != rows or result.output_commit_status != "committed"
        or not result.output_io_performed or result.native_io_certificate_status != "certified"
        or result.envelope.field_bool("native_vortex_array_sink_dtype_and_row_count_validated") is not True
        or result.envelope.field_bool("native_vortex_array_sink_source_generation_validated") is not True
    ):
        raise FoundryBoundaryError(
            "SL_FOUNDRY_STAGED_OUTPUT_INVALID", "native writer did not commit every row", category="execution"
        )
    return rows


def publish(
    frame: Any, spec: FoundryOutputSpec, scratch: Path, check: bool, expected_rows: int | None,
    *, job: JobResources | None = None, verify_views: Callable[[], None] | None = None,
    before_commit: Callable[[Callable[[], None]], None] | None = None,
) -> FoundryPublishedOutput:
    handle = spec.handle
    fmt = spec.output_format
    # Inspect without invoking a host property before the result is ready.
    file_output = fmt == "vortex" or (
        inspect.getattr_static(handle, "write_table_from_path", None) is not None
        or getattr(handle, "accepts_staged_path", False)
        or inspect.getattr_static(handle, "path_for_write_table", None) is not None
    )
    if spec.target_filename is not None and not file_output:
        raise FoundryBoundaryError(
            "SL_FOUNDRY_INVALID_PATH", "a table-only output has no file name"
        )
    write_table = None if file_output else getattr(handle, "write_table", None)
    if not file_output and not callable(write_table):
        raise FoundryBoundaryError(
            "SL_FOUNDRY_UNSUPPORTED_OUTPUT_HANDLE", "output must accept a file or write_table()"
        )
    set_mode = getattr(handle, "set_mode", None)
    if spec.write_mode == "append" and not callable(set_mode) and (
        fmt != "vortex" or not callable(getattr(handle, "filesystem", None))
    ):
        raise FoundryBoundaryError(
            "SL_FOUNDRY_UNSUPPORTED_WRITE_MODE", "append requires an explicit host write mode"
        )
    identity = _resource_identity(spec)
    with tempfile.TemporaryDirectory(prefix="publish-", dir=scratch) as directory, ExitStack() as owners:
        start = time.monotonic_ns()
        if job is not None:
            job.check_plan(frame)
        if verify_views is not None:
            verify_views()
        file = None
        spill = job.spill if job is not None else None
        if file_output:
            file = Path(directory) / (spec.target_filename or "output" + _FORMAT_EXTENSIONS[fmt])
            result = frame.write(file, output_format=fmt, check=check, spill=spill)
        else:
            result = frame.collect(check=check, spill=spill)
        action_nanos = time.monotonic_ns() - start
        rows = _validate_result(result, file=file)
        # Host callbacks may change the view or replace the private result
        # before delivery. Keep the writer's generation until handoff.
        staged = None if file is None else _LocalPart(file, file.lstat(), file.parent.lstat(), exclusive=False)
        if job is not None:
            job.verify(result)
        # Both native file sinks reopened and validated the completed bytes
        # before commit. Their logical schema comes from this same producer,
        # including dynamically bound fields and zero-row results.
        fields = tuple((name, dtype.label) for name, dtype in result.schema)
        table = None
        if file is None:
            table = job.export(result) if job is not None else result.to_arrow()
        if (table is not None and (
            table.num_rows != rows or table.column_names != [name for name, _ in fields]
        )) or (expected_rows is not None and rows != expected_rows):
            raise FoundryBoundaryError(
                "SL_FOUNDRY_STAGED_OUTPUT_INVALID", "the native and delivered row counts or field names differ"
            )

        def check_bindings() -> None:
            if _resource_identity(spec) != identity:
                raise FoundryBoundaryError("SL_FOUNDRY_RESOURCE_MISMATCH", "output changed during execution")
            if verify_views is not None:
                verify_views()

        def check_handoff() -> None:
            check_bindings()
            if staged is not None and not staged.unchanged():
                raise FoundryBoundaryError(
                    "SL_FOUNDRY_STAGED_OUTPUT_INVALID", "completed native file changed before handoff"
                )

        check_bindings()
        handed_to_host = None
        try:
            if callable(set_mode):
                _acknowledge(set_mode("replace" if spec.write_mode == "snapshot" else spec.write_mode))
            if file is None:
                if callable(set_mode):
                    check_bindings()
                _acknowledge(write_table(table))
            elif fmt == "parquet":
                handed_to_host = _write_parquet(handle, spec, file, owners, check_handoff)
            else:
                _write_vortex(handle, spec, file, check_handoff)
            commit = getattr(handle, "commit", None)
            committed = callable(commit)
            if committed:
                def verify_delivery() -> None:
                    check_bindings()
                    if handed_to_host is not None:
                        handed_to_host.verify()

                if before_commit is None:
                    verify_delivery()
                else:
                    before_commit(verify_delivery)
                _acknowledge(commit())
            elif before_commit is not None:
                raise FoundryBoundaryError(
                    "SL_INCREMENTAL_UNCONFIRMED_OUTPUT", "the host's commit operation is unavailable"
                )
        except BaseException as error:
            if handed_to_host is not None:
                handed_to_host.withdraw()
            if not isinstance(error, Exception) or isinstance(error, ShardLoomError):
                raise
            if isinstance(error, PermissionError):
                raise FoundryBoundaryError(
                    "SL_FOUNDRY_OUTPUT_ACCESS_DENIED", f"permission denied publishing output: {error}",
                    category="security",
                ) from None
            raise FoundryBoundaryError(
                "SL_FOUNDRY_PUBLICATION_FAILED", f"Foundry output publication failed: {error}",
                category="execution",
            ) from None
        return FoundryPublishedOutput(
            resource_kind=spec.resource_kind, output_format="arrow" if file is None else fmt,
            write_mode=spec.write_mode,
            row_count=rows, schema_fields=fields,
            commit_status="committed" if committed else "handed_to_host",
            general_foundry_tabular_support=fmt != "vortex",
            materialization_boundary=("arrow_table" if file is None else "staged_" + fmt),
            action_nanos=action_nanos,
            engine_nanos=result.envelope.field_int("native_query_execution_nanos"),
            publication_nanos=time.monotonic_ns() - start - action_nanos,
            **identity,
        )
