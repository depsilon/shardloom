# SPDX-License-Identifier: Apache-2.0
"""Fingerprint the entire Python implementation used by a native acceptance run."""

from __future__ import annotations

import hashlib
from pathlib import Path

PACKAGE = Path(__file__).resolve().parents[1] / "python" / "src" / "shardloom"


def python_source_hash(root: Path = PACKAGE) -> str:
    """Retain the resident call-path digest format and include all nested modules."""
    if not (root / "__init__.py").is_file():
        raise ValueError(f"ShardLoom Python package is absent from {root}")
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*.py")):
        digest.update(path.relative_to(root).as_posix().encode())
        module = hashlib.sha256()
        with path.open("rb") as source:
            for block in iter(lambda: source.read(1024 * 1024), b""):
                module.update(block)
        digest.update(module.digest())
    return digest.hexdigest()


def verify_python_source(expected: str, *, root: Path = PACKAGE, loaded: str | None = None) -> None:
    """Re-enumerate modules so additions and removals also invalidate the result."""
    if loaded is not None and Path(loaded).resolve(strict=True) != (root / "__init__.py").resolve(strict=True):
        raise ValueError("the imported ShardLoom package differs from the recorded source")
    if python_source_hash(root) != expected:
        raise ValueError("the ShardLoom Python implementation changed during acceptance")
