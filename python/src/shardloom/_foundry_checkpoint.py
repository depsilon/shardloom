# SPDX-License-Identifier: Apache-2.0
"""Single-writer, local Vortex checkpoints for transactional Foundry adapters.

The staged manifest doubles as a retry record. A host acknowledgement and
renaming a file cannot be one atomic transaction. Only complete replacement
is replayable, and only for the exact outstanding delivery.
"""

from __future__ import annotations

from collections.abc import Callable
from contextlib import contextmanager
import errno
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
from typing import TYPE_CHECKING, Any, Iterator

from ._compat import dataclass
from ._foundry_files import LocalFile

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


def _retire_state(directory: Path, parent: os.stat_result, groups: LocalFile | None) -> None:
    # A host can move the directory or replace individual files. Never
    # reacquire ownership by name after a callback or recurse into the tree.
    try:
        if groups is not None:
            groups.withdraw()
        if os.path.samestat(directory.lstat(), parent):
            directory.rmdir()
    except (FileNotFoundError, NotADirectoryError):
        return
    except OSError as error:
        if error.errno not in (errno.ENOTEMPTY, errno.EEXIST):
            raise


@dataclass(slots=True)
class _Candidate:
    file: Path
    parent: os.stat_result
    groups: LocalFile | None = None
    staged: bool = False

    def written(self) -> None:
        self.groups = LocalFile(self.file, self.file.lstat(), self.parent)
        if not self.groups.unchanged():
            raise _corrupt()


class IncrementalCheckpointStore:
    """Use one private local directory with hard links and atomic replacement."""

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

    def _read(self, path: Path) -> tuple[dict[str, Any] | None, LocalFile | None]:
        content = self._manifest(path)
        if content is None:
            return None, None
        try:
            file = self._payload(content)
            groups = LocalFile(file, file.lstat(), file.parent.lstat())
            if (not groups.unchanged() or _payload_checksum(file) != content["state_sha256"]
                    or not groups.unchanged()):
                raise _corrupt()
            return content, groups
        except (ValueError, KeyError, TypeError, OSError, RecursionError) as error:
            raise _corrupt() from error

    def _outstanding(self, prior: dict[str, Any] | None) -> dict[str, Any] | None:
        pending, _ = self._read(self._pending)
        if pending is not None and (
            pending["parent_sha256"] != _parent_digest(prior)
            or prior is not None and pending["state_directory"] == prior["state_directory"]
        ):
            raise _corrupt()
        return pending

    def load(self) -> dict[str, Any] | None:
        """Read the last confirmed checkpoint and verify the retained Vortex bytes."""
        with self._exclusive():
            return self._read(self.path)[0]

    @contextmanager
    def _candidate(self) -> Iterator[_Candidate]:
        directory = Path(tempfile.mkdtemp(prefix=self._prefix, dir=self.path.parent))
        candidate = _Candidate(directory / "groups.vortex", directory.lstat())
        try:
            yield candidate
        finally:
            # An unrelated pending record never owns this attempt's bytes.
            if not candidate.staged:
                _retire_state(directory, candidate.parent, candidate.groups)

    def _stage(
        self, candidate: _Candidate, record: dict[str, Any], previous: dict[str, Any] | None,
        verify: Callable[[], None],
    ) -> None:
        file = candidate.file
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
        parent = self.path.parent.lstat()
        fd, tmp_name = tempfile.mkstemp(prefix=".ckpt-", suffix=".json", dir=self.path.parent)
        draft = Path(tmp_name)
        installed = None
        part = None
        try:
            with os.fdopen(fd, "wb") as handle:
                installed = os.fstat(handle.fileno())
                handle.write(raw)
                handle.flush()
                os.fsync(handle.fileno())
            # Windows can update timestamps on close. Check the opened
            # file's identity before recording its final write metadata.
            part = LocalFile(draft, draft.lstat(), parent)
            if not os.path.samestat(installed, part.installed):
                raise _corrupt()
            # Hashing and syncing the Vortex state can be substantial. Fence
            # the view and the output after that work, before recording a retry.
            verify()
            self._verify_slots(previous, None)
            if not part.unchanged():
                raise _corrupt()
            try:
                # Publish without overwriting a different pending delivery.
                os.link(tmp_name, self._pending)
                candidate.staged = True
            except FileExistsError:
                raise _corrupt() from None
        finally:
            # Linking changes ctime. Compare the original inode when the
            # link succeeded or writing failed before any host callback.
            if part is not None and not candidate.staged:
                if os.path.samestat(installed, part.installed):
                    part.withdraw()
            elif installed is not None:
                try:
                    if (os.path.samestat(parent, draft.parent.lstat())
                            and os.path.samestat(installed, draft.lstat())):
                        draft.unlink()
                except FileNotFoundError:
                    pass
        try:
            _sync_directory(self.path.parent)
            verify()
            self._verify_slots(previous, record)
        except BaseException:
            # The host has not been asked to commit yet. Withdraw only this
            # attempt's own retry record. Never consume a competing delivery.
            try:
                if (os.path.samestat(installed, self._pending.lstat())
                        and self._manifest(self._pending) == record):
                    self._pending.unlink()
                    candidate.staged = False
                    _sync_directory(self.path.parent)
            except FileNotFoundError:
                candidate.staged = False
            raise

    def _verify_slots(self, previous: dict[str, Any] | None, pending: dict[str, Any] | None) -> None:
        # Check both bounded manifests around the host's commit callback.
        # The native source owner verifies the Vortex payload separately.
        if self._manifest(self.path) != previous or self._manifest(self._pending) != pending:
            raise _corrupt()

    def _confirm(
        self, previous: dict[str, Any] | None, pending: dict[str, Any], old: LocalFile | None,
    ) -> None:
        self._verify_slots(previous, pending)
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
        if old is not None:
            _retire_state(old.path.parent, old.parent, old)
