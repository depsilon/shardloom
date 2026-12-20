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


BRANCH_PAIR = "3839138ac96093733a269c6c26c9238ed77ad5466a439c16caa767a1fc2ada13"
REDUCED = ("data_read_bytes", "data_read_requests", "input_batches")


def check_branch_work(prior, trace, changes):
    """Only the second read and its batch splits may change."""
    reduced = complete = 0
    for a, b, (_, delta) in zip(prior, trace, changes, strict=True):
        if a == b:
            continue
        if (any(a[k] != b[k] for k in a if k not in REDUCED)
                or any(int(b[k]) >= int(a[k]) for k in REDUCED)
                or any(delta[i] >= 0 for i in (1, 3, 5))):
            raise ValueError("changed validation, projection or cost of a reduced read")
        reduced += 1
        complete += b["data_read_bytes"] == "0"
    counts = [tuple(sum(int(row[k]) for row in rows) for k in REDUCED)
              for rows in (prior, trace)]
    if ((reduced, complete) != (60, 43)
            or counts != [(22_445_147_097, 342_631, 30_151), (5_774_570_990, 88_169, 18_311)]
            or sum(int(r["schema_discovery_read_bytes"]) for r in trace) != 58_671_985_254):
        raise ValueError("different coverage of shared CSV pages")


def check_pages(before, after, trace, lanes, *, prior=None):
    """Check both sides against the same retained workers and request IDs."""
    check_trace("csv", trace if prior is None else prior, before, lanes)
    check_trace("csv", trace, after, lanes)
    if any(a["seq"] != b["seq"] or a["rows"] != b["rows"]
           or a["packet_sha256"] == b["packet_sha256"]
           for a, b in zip(before, after, strict=True)):
        raise ValueError("missing or replayed CSV observation")
    changes = [(row, tuple(b - a for a, b in zip(clocks.phases(old, old),
                                                   clocks.phases(row, row), strict=True)))
               for old, row in zip(before, after, strict=True)]
    if prior is not None:
        check_branch_work(prior, trace, changes)
    expected = (136, 159, 159) if prior is None else (113, 107, 112)
    if tuple(sum(delta[i] < 0 for _, delta in changes) for i in (1, 3, 5)) != expected:
        raise ValueError("changed per-request results")
    return changes


def report(*, regressions=False, branches=False):
    directory, commitment = (HERE / "branches", BRANCH_PAIR) if branches else (HERE, PAIR)
    baseline, digest = ((control.OWNERS, control.OWNER_RUNS) if branches
                        else (control.HERE, control.RUNS))
    totals, _, pairs = control.verified(owners=branches)
    parent = json.loads(formats.checked(baseline / "runs.json", digest))["candidate"]
    pair = json.loads(formats.checked(directory / "verified.json", commitment))
    run = json.loads(formats.checked(directory / "run.json", pair["manifest"]))
    validate_pair(pair, run, parent, "csv")
    if not branches and pair["trace"] != pair["prior_trace"]:
        raise ValueError("the two CSV reader traces must match")

    def saved(name):
        return formats.rows(baseline / "candidate" / name, parent["files"][name])

    main = [row for row, _, _ in pairs]
    previous = saved("formats.csv")
    current = formats.rows(directory / "observations.csv", run["observations"])
    known = {row["current_packet_sha256"] for row in main}
    known.update(row["packet_sha256"] for row in previous)
    if any(row["packet_sha256"] in known for row in current):
        raise ValueError("prior packet reused")
    old_sources = index(saved("sources.csv"), "format", "profile", "table")
    files = formats.rows(directory / "sources.csv", run["sources"])
    check_files("csv", files, old_sources)
    recipe = json.loads(formats.checked(clocks.ROOT / "native-requests-2026-12-13/requests.json",
                                        clocks.DECLARATIONS))
    formats.validate_sources([r for r in old_sources.values() if r["format"] != "csv"] + files, recipe)
    extra = [r for r in previous if r["format"] != "csv"] + current
    fresh = formats.validate_requests(main, extra, denied=None)["csv"]
    if any(fresh[i] >= totals["csv"][i] for i in (1, 3, 5)):
        raise ValueError("CSV retention requires lower complete totals")
    lanes = [r for r in saved("source-workers.csv") if r["format"] == "csv"]
    trace = formats.rows(directory / "reader.csv", pair["trace"])
    prior = formats.rows(directory / "prior-reader.csv", pair["prior_trace"]) if branches else None
    changes = check_pages([r for r in previous if r["format"] == "csv"], current, trace,
                          lanes, prior=prior)
    if regressions:
        for row, delta in changes:
            if delta[1] > 0:
                print(row["seq"], row["query"], *(f"{delta[i]:+.9f}" for i in (1, 3, 5)))
    totals["csv"] = fresh
    return clocks.table(totals, columns=formats.COLUMNS)


if __name__ == "__main__":
    print(report(regressions="--regressions" in sys.argv, branches="--branches" in sys.argv))
