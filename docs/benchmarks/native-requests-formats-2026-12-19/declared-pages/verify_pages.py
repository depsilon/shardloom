# SPDX-License-Identifier: Apache-2.0
"""Verify the one CSV pass against the retained first-use build, offline."""
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "first-use"))
import verify_first_use as control
from verify_inputs import clocks, formats, index
from verify_scoped import check_files, check_trace, validate_pair

PAIR = "651d007f2fb9abd85e2235f589076703c049d1099685ee7eb2646cdcd2b3509d"


def check_pages(before, after, trace, lanes):
    """The rows, byte counts and batch boundaries must still agree on every call."""
    for rows in (before, after):
        check_trace("csv", trace, rows, lanes)
    if any(a["seq"] != b["seq"] or a["rows"] != b["rows"]
           or a["packet_sha256"] == b["packet_sha256"]
           for a, b in zip(before, after, strict=True)):
        raise ValueError("missing or replayed CSV observation")
    changes = [(row, tuple(b - a for a, b in zip(clocks.phases(old, old),
                                                   clocks.phases(row, row), strict=True)))
               for old, row in zip(before, after, strict=True)]
    if tuple(sum(delta[i] < 0 for _, delta in changes) for i in (1, 3, 5)) != (136, 159, 159):
        raise ValueError("changed per-request results")
    return changes


def report(*, regressions=False):
    totals, _, pairs = control.verified()
    parent = json.loads(formats.checked(control.HERE / "runs.json", control.RUNS))["candidate"]
    pair = json.loads(formats.checked(HERE / "verified.json", PAIR))
    run = json.loads(formats.checked(HERE / "run.json", pair["manifest"]))
    validate_pair(pair, run, parent, "csv")
    if pair["trace"] != pair["prior_trace"]:
        raise ValueError("the two CSV reader traces must match")

    def saved(name):
        return formats.rows(control.HERE / "candidate" / name, parent["files"][name])

    main = [row for row, _, _ in pairs]
    previous = saved("formats.csv")
    current = formats.rows(HERE / "observations.csv", run["observations"])
    known = {row["current_packet_sha256"] for row in main}
    known.update(row["packet_sha256"] for row in previous)
    if any(row["packet_sha256"] in known for row in current):
        raise ValueError("prior packet reused")
    old_sources = index(saved("sources.csv"), "format", "profile", "table")
    files = formats.rows(HERE / "sources.csv", run["sources"])
    check_files("csv", files, old_sources)
    recipe = json.loads(formats.checked(clocks.ROOT / "native-requests-2026-12-13/requests.json",
                                        clocks.DECLARATIONS))
    formats.validate_sources([r for r in old_sources.values() if r["format"] != "csv"] + files, recipe)
    extra = [r for r in previous if r["format"] != "csv"] + current
    fresh = formats.validate_requests(main, extra, denied=None)["csv"]
    if any(fresh[i] >= totals["csv"][i] for i in (1, 3, 5)):
        raise ValueError("CSV retention requires lower complete totals")
    lanes = [r for r in saved("source-workers.csv") if r["format"] == "csv"]
    trace = formats.rows(HERE / "reader.csv", pair["trace"])
    changes = check_pages([r for r in previous if r["format"] == "csv"], current, trace, lanes)
    if regressions:
        for row, delta in changes:
            if delta[1] > 0:
                print(row["seq"], row["query"], *(f"{delta[i]:+.9f}" for i in (1, 3, 5)))
    totals["csv"] = fresh
    return clocks.table(totals, columns=formats.COLUMNS)


if __name__ == "__main__":
    print(report(regressions="--regressions" in sys.argv))
