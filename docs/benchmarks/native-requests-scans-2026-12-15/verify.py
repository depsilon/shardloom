# SPDX-License-Identifier: Apache-2.0
"""Check this snapshot and all of its predecessors without executing queries."""

import runpy
from pathlib import Path


if __name__ == "__main__":
    directory = Path(__file__).resolve().parent
    series = runpy.run_path(str(directory.parent / "verify_native_requests.py"))
    series["verify"](directory)
