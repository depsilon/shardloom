# SPDX-License-Identifier: Apache-2.0
"""Single-writer, local Vortex checkpoints for transactional Foundry adapters.

The staged manifest doubles as a retry record. A host acknowledgement and
renaming a file cannot be one atomic transaction. Only complete replacement
is replayable, and only for the exact outstanding delivery.
"""

from __future__ import annotations

from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
from typing import TYPE_CHECKING, Any, Iterator

if TYPE_CHECKING:
    from .foundry import FoundryBoundaryError

INCREMENTAL_STATE_SCHEMA_VERSION = "shardloom.foundry_incremental_state.v2"
# Match the commit manifest budget. Group rows live only in the Vortex payload.
_MAX_MANIFEST_BYTES = 1 << 20


def _checksum(value: dict[str, Any]) -> str:
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _payload_checksum(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _corrupt() -> FoundryBoundaryError:
    from .foundry import FoundryBoundaryError

    return FoundryBoundaryError(
        "SL_INCREMENTAL_CORRUPT_CHECKPOINT",
        "checkpoint metadata or its native Vortex payload is missing, incompatible or damaged",
        suggested_next_step="Rebuild from a complete snapshot under a new checkpoint path.",
    )


def _validate_header(record: dict[str, Any]) -> None:
    """Check the fields used for replay before selecting a state transition."""
    from .foundry import (
        _ALLOWED_READ_STRATEGIES, _ALLOWED_RESOURCE_KINDS, _ALLOWED_OUTPUT_FORMATS, _FILE_FORMATS,
    )

    def named(value: Any) -> bool:
        return isinstance(value, str) and bool(value.strip())

    def names(value: Any) -> bool:
        return isinstance(value, list) and all(map(named, value))

    def optional_digest(value: Any) -> bool:
        return value is None or isinstance(value, str) and bool(re.fullmatch("[0-9a-f]{64}", value))

    identity, delivery = record["identity"], record["delivery"]
    source, target, op = identity["source"], identity["target"], identity["operator"]
    tx = record["last_transaction_rid"]
    previous = delivery["previous"]
    groups, sums, types = op["group_by"], op["sum"], record["column_types"]
    views = delivery["views"]
    if (
        record["schema_version"] != INCREMENTAL_STATE_SCHEMA_VERSION
        or not optional_digest(record["parent_sha256"])
        or not named(tx) or tx != delivery["transaction"]
        or previous is not None and (not named(previous) or previous == tx)
        or type(delivery["replacement"]) is not bool
        or not names(source) or len(source) != 3 or source[0] not in _ALLOWED_RESOURCE_KINDS
        or not isinstance(target, list) or len(target) != 5 or not names(target[:4])
        or target[0] not in _ALLOWED_RESOURCE_KINDS or target[3] not in _ALLOWED_OUTPUT_FORMATS
        or target[4] is not None and not named(target[4])
        or not named(op["version"]) or not named(op["count"])
        or op["operation"] is not None and not named(op["operation"])
        or not groups or not names(groups) or not isinstance(sums, list)
        or any(not names(pair) or len(pair) != 2 for pair in sums)
        or not names(types) or len(types) != len(groups) + len(sums)
        or type(record["group_count"]) is not int or record["group_count"] < 0
        or not isinstance(views, list) or len(views) not in (1, 2)
    ):
        raise _corrupt()
    for index, view in enumerate(views):
        if (
            [view["rid"], view["branch"]] != source[1:] or view["transaction_rid"] != tx
            or view["read_mode"] != ("current", "added")[index]
            or view["read_strategy"] not in _ALLOWED_READ_STRATEGIES
            or not optional_digest(view["schema_sha256"])
            or view["input_format"] is not None and view["input_format"] not in _FILE_FORMATS
            or view["start_transaction_rid"] is not None and not named(view["start_transaction_rid"])
            or (view["snapshot_id"] is not None and type(view["snapshot_id"]) is not int
                and not named(view["snapshot_id"]))
            or index and not delivery["replacement"] and view["start_transaction_rid"] not in (None, previous)
        ):
            raise _corrupt()


def _parent_digest(record: dict[str, Any] | None) -> str | None:
    return _checksum(record) if record is not None else None


def _sync_directory(path: Path) -> None:
    if os.name == "posix":
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


class IncrementalCheckpointStore:
    """Single-host state. Use a dedicated, private directory on a local filesystem."""

    def __init__(self, checkpoint_path: str | os.PathLike[str]) -> None:
        self.path = Path(checkpoint_path)
        self._pending = self.path.with_name(self.path.name + ".pending")
        self._prefix = "." + self.path.name + ".state-"

    @contextmanager
    def _exclusive(self) -> Iterator[None]:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        # Leave the lock inode in place. Unlinking it would admit two writers
        # racing on different inodes. The OS releases the lock on process exit.
        lock_path = self.path.with_name(self.path.name + ".lock")
        if lock_path.is_symlink():
            raise _corrupt()
        with lock_path.open("a+b") as lock:
            try:
                if os.name == "nt":
                    import msvcrt
                    lock.seek(0)
                    msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError:
                from .foundry import FoundryBoundaryError

                raise FoundryBoundaryError(
                    "SL_INCREMENTAL_CHECKPOINT_BUSY", "cannot acquire the checkpoint's exclusive writer lock"
                ) from None
            yield

    def _payload(self, record: dict[str, Any]) -> Path:
        name = record["state_directory"]
        if not isinstance(name, str) or not re.fullmatch(re.escape(self._prefix) + r"[a-z0-9_]+", name):
            raise _corrupt()
        directory = self.path.parent / name
        if directory.is_symlink():
            raise _corrupt()
        return directory / "groups.vortex"

    def _manifest(self, path: Path) -> dict[str, Any] | None:
        if path.is_symlink():
            raise _corrupt()
        try:
            with path.open("rb") as handle:
                raw = handle.read(_MAX_MANIFEST_BYTES + 1)
        except FileNotFoundError:
            return None
        except OSError as error:
            raise _corrupt() from error
        if len(raw) > _MAX_MANIFEST_BYTES:
            raise _corrupt()
        try:
            data = json.loads(raw)
            content = data["content"]
            if data["sha256"] != _checksum(content):
                raise _corrupt()
            _validate_header(content)
            return content
        except (ValueError, KeyError, TypeError, RecursionError) as error:
            raise _corrupt() from error

    def _read(self, path: Path) -> dict[str, Any] | None:
        content = self._manifest(path)
        if content is None:
            return None
        try:
            file = self._payload(content)
            if file.is_symlink() or not file.is_file() or _payload_checksum(file) != content["state_sha256"]:
                raise _corrupt()
            return content
        except (ValueError, KeyError, TypeError, OSError, RecursionError) as error:
            raise _corrupt() from error

    def _outstanding(self, prior: dict[str, Any] | None) -> dict[str, Any] | None:
        pending = self._read(self._pending)
        if pending is not None and (
            pending["parent_sha256"] != _parent_digest(prior)
            or prior is not None and pending["state_directory"] == prior["state_directory"]
        ):
            raise _corrupt()
        return pending

    def load(self) -> dict[str, Any] | None:
        """Read the last confirmed checkpoint and verify the retained Vortex bytes."""
        with self._exclusive():
            return self._read(self.path)

    @contextmanager
    def _candidate(self) -> Iterator[Path]:
        directory = Path(tempfile.mkdtemp(prefix=self._prefix, dir=self.path.parent))
        file = directory / "groups.vortex"
        try:
            yield file
        finally:
            # This method is used only with both manifest slots known under
            # the writer lock. Keep the staged bytes once recovery may need them.
            if not self._pending.exists():
                file.unlink(missing_ok=True)
                directory.rmdir()

    def _stage(
        self, file: Path, record: dict[str, Any], previous: dict[str, Any] | None,
    ) -> None:
        record.update(
            schema_version=INCREMENTAL_STATE_SCHEMA_VERSION,
            parent_sha256=_parent_digest(previous),
            state_directory=file.parent.name,
            state_sha256=_payload_checksum(file),
        )
        _validate_header(record)
        with file.open("rb") as source:
            os.fsync(source.fileno())
        _sync_directory(file.parent)
        data = {"content": record, "sha256": _checksum(record)}
        raw = json.dumps(data, sort_keys=True, allow_nan=False).encode("utf-8")
        if len(raw) > _MAX_MANIFEST_BYTES:
            from .foundry import FoundryBoundaryError

            raise FoundryBoundaryError(
                "SL_INCREMENTAL_CHECKPOINT_TOO_LARGE", "checkpoint metadata exceeds the 1 MiB limit",
                category="resource",
            )
        fd, tmp_name = tempfile.mkstemp(prefix=".ckpt-", suffix=".json", dir=self.path.parent)
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(raw)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_name, self._pending)
            _sync_directory(self.path.parent)
        finally:
            Path(tmp_name).unlink(missing_ok=True)

    def _confirm(self, previous: dict[str, Any] | None, pending: dict[str, Any]) -> None:
        # The native source owner has verified the Vortex generation. Recheck
        # just the bounded manifests before replacing the confirmed slot.
        if self._manifest(self.path) != previous or self._manifest(self._pending) != pending:
            raise _corrupt()
        try:
            os.replace(self._pending, self.path)
            _sync_directory(self.path.parent)
        except OSError as error:
            from .foundry import FoundryBoundaryError

            raise FoundryBoundaryError(
                "SL_INCREMENTAL_CHECKPOINT_COMMIT_FAILED",
                "host committed the snapshot but its checkpoint was not confirmed. Retry this exact delivery.",
                category="execution",
            ) from error
        if previous is not None:
            old = self._payload(previous)
            old.unlink(missing_ok=True)
            old.parent.rmdir()
