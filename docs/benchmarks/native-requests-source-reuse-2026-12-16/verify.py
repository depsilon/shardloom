# SPDX-License-Identifier: Apache-2.0
"""Verify the complete source reuse series and its predecessors offline."""

import runpy
from pathlib import Path


if __name__ == "__main__":
    directory = Path(__file__).resolve().parent
    series = runpy.run_path(str(directory.parent / "verify_native_requests.py"))
    trials = [
        series["ROOT"] / item.directory
        for item in series["SERIES"]
        if (series["ROOT"] / item.directory).parent == directory
    ]
    if set(trials) != {path.parent for path in directory.glob("*/requests.json")}:
        raise SystemExit("Trial inventory differs from the recorded series")
    series["verify"](trials[-1])
