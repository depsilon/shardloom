# SPDX-License-Identifier: Apache-2.0
"""Shared validation for the optional data workflow surfaces."""

from __future__ import annotations

import json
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
