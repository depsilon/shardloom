# SPDX-License-Identifier: Apache-2.0
"""Keep the public timeout compatible with both Python timeout hierarchies."""

from __future__ import annotations

import subprocess

from .errors import ShardLoomError, _configuration_diagnostic


class ShardLoomTimeoutError(ShardLoomError, subprocess.TimeoutExpired, TimeoutError):
    """An execution deadline expired, preserving both historical timeout catches."""

    def __init__(self, command, timeout, output=None, stderr=None, *, message=None):
        subprocess.TimeoutExpired.__init__(self, command, timeout, output, stderr)
        self.message = message
        self.diagnostics = (_configuration_diagnostic(
            "SL_EXECUTION_TIMEOUT", str(self),
            "Inspect output destinations before explicitly retrying with a suitable deadline.",
            category="execution",
        ),)

    def __str__(self) -> str:
        return self.message or subprocess.TimeoutExpired.__str__(self)
