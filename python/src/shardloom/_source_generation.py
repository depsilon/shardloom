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


def _changed(message):
    return AIWorkflowBoundaryError(
        "SL_AI_SOURCE_GENERATION_CHANGED", message,
        suggested_next_step="Re-open the dataset on the new committed source generation.",
    )


def _operation(owner):
    from ._native_backend import native_resources
    from .execution_resources import local_resources

    budget = local_resources(inherited=owner.resources, limits=owner.resource_limits)
    backend = owner.client._native_backend_for(budget)
    return backend, dict(resources=native_resources(backend.module, budget), timeout=backend.timeout)


def _capture(sources, owner, destination=None):
    from ._native_backend import _checked_native_call

    backend, options = _operation(owner)
    return _checked_native_call(sources.capture, backend.session, destination=destination, **options)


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
            if self._sources is not None:
                if owner is None:
                    from ._native_backend import _checked_native_call
                    digest = _checked_native_call(self._sources.current_generation, timeout=self._timeout)
                else:
                    digest, _ = _capture(self._sources, owner, destination)
                if digest != self._digest:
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
    from ._native_backend import _checked_native_call

    backend, options = _operation(frame)
    plan = backend.declaration(frame, inspect_only=inspect_only)
    sources = _checked_native_call(plan.local_sources, **options)
    if sources is None:
        generation_id(supplied, frame)
        return supplied
    if supplied is not None and not isinstance(supplied, SourceGenerationToken):
        raise _changed("expected a source generation token")
    digest, collection = _capture(sources, frame)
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
    return SourceGenerationToken((), sources, digest, backend.timeout)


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
