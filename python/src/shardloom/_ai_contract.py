# SPDX-License-Identifier: Apache-2.0
"""Shared validation for the optional data workflow surfaces."""

from __future__ import annotations

import json
import math
import os
from pathlib import Path
import re
import tempfile
from collections.abc import Mapping
from typing import Any

from .errors import NO_FALLBACK_REASON, ShardLoomError
from .models import Diagnostic, FallbackStatus

_SAFE_SQL_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z_0-9]*$")


class AIWorkflowError(ShardLoomError, RuntimeError):
    """Explicit error raised by the ShardLoom AI workflow module (no fallback)."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        suggested_next_step: str = "Inspect schema, generation, or parameters and retry.",
        category: str = "configuration",
    ) -> None:
        super().__init__(message)
        self.code = code
        self.fallback_attempted = False
        self.external_engine_invoked = False
        self.fallback = FallbackStatus(
            attempted=False,
            allowed=False,
            engine=None,
            reason=NO_FALLBACK_REASON,
        )
        self.diagnostics = (
            Diagnostic(
                code=code,
                severity="error",
                category=category,
                message=message,
                feature="ai_data_workflows",
                reason=message,
                suggested_next_step=suggested_next_step,
                fallback=self.fallback,
            ),
        )


class AIWorkflowBoundaryError(AIWorkflowError):
    """Explicit shape, device, generation, or unsupported-boundary error."""


def _validate_identifier(name: str, label: str = "column") -> str:
    if not isinstance(name, str) or _SAFE_SQL_IDENTIFIER_RE.fullmatch(name) is None:
        raise AIWorkflowBoundaryError(
            "SL_AI_INVALID_IDENTIFIER",
            f"{label} {name!r} must be a valid SQL identifier",
        )
    return name


def _read_state(path: str | os.PathLike[str]) -> dict[str, Any]:
    return _parse_state(Path(path).read_text(encoding="utf-8"))


def _parse_state(text: str) -> dict[str, Any]:
    """Read inert persisted state without accepting overwritten fields."""
    def unique_object(pairs):
        obj = {}
        for name, value in pairs:
            if name in obj:
                raise ValueError("duplicate JSON field in saved state")
            obj[name] = value
        return obj

    state = json.loads(text, object_pairs_hook=unique_object)
    if not isinstance(state, dict):
        raise ValueError("saved state requires an object")
    return state


def _atomic_write_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(payload, indent=2, sort_keys=True, allow_nan=False) + "\n"
    fd, tmp_name = tempfile.mkstemp(prefix=".sl-ai-", suffix=".json", dir=path.parent)
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, path)
    finally:
        tmp_path.unlink(missing_ok=True)


def _limit(k: int) -> int:
    if type(k) is not int or not 0 < k <= (1 << 63) - 1:
        raise AIWorkflowBoundaryError("SL_AI_INVALID_K", "k must be a positive signed 64-bit integer")
    return k


def _finite(value: object) -> bool:
    try:
        return type(value) in (int, float) and math.isfinite(value)
    except OverflowError:
        return False


def _id_type(dtype) -> str:
    from ._vector import INTEGERS

    if dtype.name not in INTEGERS and dtype.name != "utf8":
        raise AIWorkflowBoundaryError("SL_AI_DOCUMENT_ID", "document IDs require an integer or text column")
    return dtype.name
