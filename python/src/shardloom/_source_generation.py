# SPDX-License-Identifier: Apache-2.0
"""Caller-supplied paths or local input membership from a bound native plan."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import field
import hashlib
import os
from pathlib import Path
from typing import Any

from ._ai_contract import AIWorkflowBoundaryError
from ._compat import dataclass
from .errors import ShardLoomCommandError
from ._native_generation import generation_matches, local_generation


def _changed(message):
    return AIWorkflowBoundaryError(
        "SL_AI_SOURCE_GENERATION_CHANGED", message,
        suggested_next_step="Re-open the dataset on the new committed source generation.",
    )


@dataclass(frozen=True, slots=True)
class SourceGenerationToken:
    """File generation evidence for a dataset or index. Paths remain caller-owned."""

    snapshots: tuple[tuple[str, bool, int, int], ...]
    _sources: Any = field(default=None, compare=False, repr=False)
    _digest: str | None = field(default=None, repr=False)
    _timeout: float | None = field(default=None, compare=False, repr=False)

    @classmethod
    def from_paths(cls, paths: Sequence[str | os.PathLike[str]]) -> SourceGenerationToken:
        snaps: list[tuple[str, bool, int, int]] = []
        for raw in paths:
            # Retain the caller's path so replacing a symlink is observable.
            path = Path(raw).absolute()
            if not path.exists():
                snaps.append((str(path), False, 0, 0))
                continue
            digest = hashlib.sha256()
            total_size = 0
            entries = [path]
            if path.is_dir():
                entries.extend(sorted(child for child in path.rglob("*") if child.is_file()))
            for entry in entries:
                st = entry.stat()
                if entry != path or path.is_file():
                    total_size += st.st_size
                identity = (os.fspath(entry.relative_to(path)), st.st_dev, st.st_ino,
                            st.st_size, st.st_mtime_ns, st.st_ctime_ns)
                digest.update(repr(identity).encode("utf-8", "surrogateescape"))
            snaps.append((str(path), True, total_size, int.from_bytes(digest.digest(), "big")))
        return cls(snapshots=tuple(snaps))

    @classmethod
    def from_frame(cls, frame: Any) -> SourceGenerationToken:
        """Capture active native file sources, including the membership of collections."""
        token = bound_generation(frame, None, inspect_only=True)
        if token is None:
            raise _changed("the plan has no local file generation")
        return token

    def verify_unchanged(self) -> None:
        """Recheck the same source names against the original generation."""
        self._verify(None)

    def _verify(self, owner, destination=None):
        try:
            if self._sources is not None and not generation_matches(
                self._sources, self._digest, self._timeout, owner, destination,
            ):
                raise _changed("local input files or membership changed")
            if self.snapshots:
                current = SourceGenerationToken.from_paths([s[0] for s in self.snapshots])
                if current.snapshots != self.snapshots:
                    raise _changed("underlying source changed or disappeared during active dataset epoch/index access")
        except OSError as exc:
            raise _changed("a required source is unavailable") from exc
        except ShardLoomCommandError as exc:
            if any(item.code == "SL_INVALID_INPUT" for item in exc.diagnostics):
                raise _changed("the input generation or publication target is no longer valid") from exc
            raise

    @property
    def _comparison(self):
        return hashlib.sha256(repr((self.snapshots, self._digest)).encode("utf-8")).hexdigest()


def generation_id(token, ctx, *, destination=None):
    if token is None:
        return None
    if (not isinstance(token, SourceGenerationToken)
            or (not token.snapshots and token._sources is None)
            or not all(s[1] for s in token.snapshots)):
        raise _changed("generation tracking requires existing sources")
    token._verify(ctx, destination)
    return token._comparison


def bound_generation(frame, supplied, *, inspect_only=False):
    """Bind actual used file leaves without retaining plans, results or producers."""
    current = local_generation(frame, inspect_only=inspect_only)
    if current is None:
        generation_id(supplied, frame)
        return supplied
    if supplied is not None and not isinstance(supplied, SourceGenerationToken):
        raise _changed("expected a source generation token")
    sources, digest, collection, timeout = current
    if supplied is not None:
        if supplied._sources is None:
            generation_id(supplied, frame)
            tracked = {Path(entry[0]) for entry in supplied.snapshots}
            if collection or not tracked.issuperset(sources.paths):
                raise _changed("use SourceGenerationToken.from_frame for the full collection or all input files")
            return supplied
        # The current listing proves the whole declaration and membership.
        # Rebind checks to this session even when the original context closed.
        if supplied.snapshots or digest != supplied._digest:
            raise _changed("generation differs from the sources used by the plan")
    return SourceGenerationToken((), sources, digest, timeout)


def dataset_generation(source, token):
    """Check the actual plan when a dataset requests generation tracking."""
    if token is None:
        return None
    from .query import LazyFrame

    if not isinstance(token, SourceGenerationToken):
        raise _changed("expected a source generation token")
    if isinstance(source, LazyFrame) and source.client.transport == "native":
        return bound_generation(source, token)
    token.verify_unchanged()
    return token
