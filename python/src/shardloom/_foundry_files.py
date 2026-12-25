# SPDX-License-Identifier: Apache-2.0
"""Keep local writer ownership distinct from a host-supplied path."""

from __future__ import annotations

import os
from pathlib import Path
import stat

from ._compat import dataclass


@dataclass(frozen=True, slots=True)
class LocalFile:
    """A regular file and its containing directory at handoff."""

    path: Path
    installed: os.stat_result
    parent: os.stat_result
    exclusive: bool = False

    def unchanged(self) -> bool:
        try:
            directory = self.path.parent.lstat()
            if not stat.S_ISDIR(directory.st_mode) or not os.path.samestat(directory, self.parent):
                return False
            current = self.path.lstat()
        except (FileNotFoundError, NotADirectoryError):
            return False
        return (
            stat.S_ISREG(current.st_mode)
            and os.path.samestat(current, self.installed)
            and current.st_size == self.installed.st_size
            and current.st_mtime_ns == self.installed.st_mtime_ns
            and current.st_ctime_ns == self.installed.st_ctime_ns
        )

    def withdraw(self) -> None:
        if self.unchanged():
            self.path.unlink(missing_ok=True)
