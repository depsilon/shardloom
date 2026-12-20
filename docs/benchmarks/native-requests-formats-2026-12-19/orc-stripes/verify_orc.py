# SPDX-License-Identifier: Apache-2.0
"""Verify the ORC-only comparison and preserve the six other input columns."""
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "first-use"))
import verify_first_use as baseline
from verify_inputs import clocks, formats, index
from verify_scoped import check_files, check_reader_counters, check_trace, validate_pair

PAIR = "cada7954e156122a76466a3bd336a53db1798495c8d9ce56fbd42830c59a92b5"
PARENT = baseline.HERE / "selected-codes"


def compare(before, after, prior, current, lanes):
    check_trace("orc", prior, before, lanes)
    # The new workers are in the independently pinned candidate trace.
    check_reader_counters("orc", current, after)
    pairs = []
    for left, right, old, new in zip(before, after, prior, current, strict=True):
        if (old.keys() != new.keys() or left["seq"] != right["seq"] or left["rows"] != right["rows"]
                or any(old[k] != new[k] for k in old.keys() - {"source_workers", "operator_workers"})):
            raise ValueError("changed request, stripe, byte, batch or projection coverage")
        widened = old["source_workers"] != new["source_workers"]
        if ((widened and (old["source_workers"], new["source_workers"]) != ("1", "2"))
                or (old["operator_workers"] != new["operator_workers"]
                    and (not widened or (old["operator_workers"], new["operator_workers"]) != ("1", "2")))):
            raise ValueError("unexpected worker change")
        pairs.append((right, clocks.phases(left, left), clocks.phases(right, right), widened))
    changed = [row for row in pairs if row[3]]
    workers = [(a["operator_workers"], b["operator_workers"])
               for a, b in zip(prior, current, strict=True) if a["source_workers"] != b["source_workers"]]
    if (len(changed) != 53 or workers.count(("1", "2")) != 32
            or workers.count(("1", "1")) != 19 or workers.count(("2", "2")) != 2
            or sum(row["source_workers"] == "0" for row in current) != 6):
        raise ValueError("unexpected range or operator count")
    if any(new[i] >= old[i] for _, old, new, _ in changed for i in (1, 5)):
        raise ValueError("wider reads did not all improve")
    return pairs


def verified():
    totals, _, original = baseline.verified(selected_codes=True)
    main = [r for r, _, _ in original]
    parent = json.loads(formats.checked(PARENT / "runs.json", baseline.CODE_RUNS))["candidate"]
    pair = json.loads(formats.checked(HERE / "verified.json", PAIR))
    run = json.loads(formats.checked(HERE / "run.json", pair["manifest"]))
    validate_pair(pair, run, parent, "orc")

    def saved(name):
        return formats.rows(PARENT / "candidate" / name, parent["files"][name])

    prior = saved("formats.csv")
    new = formats.rows(HERE / "observations.csv", run["observations"])
    seen = {r["current_packet_sha256"] for r in main} | {r["packet_sha256"] for r in prior}
    if any(r["packet_sha256"] in seen for r in new):
        raise ValueError("reused observation")
    sources = index(saved("sources.csv"), "format", "profile", "table")
    files = formats.rows(HERE / "sources.csv", run["sources"])
    check_files("orc", files, sources)
    recipe = json.loads(formats.checked(clocks.ROOT / "native-requests-2026-12-13/requests.json",
                                        clocks.DECLARATIONS))
    formats.validate_sources([r for r in sources.values() if r["format"] != "orc"] + files, recipe)
    all_inputs = [r for r in prior if r["format"] != "orc"] + new
    fresh = formats.validate_requests(main, all_inputs, denied=None)["orc"]
    if any(fresh[i] >= totals["orc"][i] for i in (1, 3, 5)):
        raise ValueError("complete ORC totals do not support retention")
    old = [r for r in prior if r["format"] == "orc"]
    lanes = [r for r in saved("source-workers.csv") if r["format"] == "orc"]
    before = formats.rows(HERE / "prior-reader.csv", pair["prior_trace"])
    after = formats.rows(HERE / "reader.csv", pair["trace"])
    pairs = compare(old, new, before, after, lanes)
    return dict(totals, orc=fresh), pairs


def report(*, regressions=False):
    totals, pairs = verified()
    lines = [clocks.table(totals, columns=formats.COLUMNS)]
    for title, selected in (("All ORC", pairs), ("One to two source workers", [p for p in pairs if p[3]]),
                            ("Unchanged worker counts", [p for p in pairs if not p[3]])):
        lines.extend(["", f"### {title} ({len(selected)})", "", "| Clock | Prior | Current | Change | Lower on |",
                      "| --- | ---: | ---: | ---: | ---: |"])
        for i, clock in enumerate(clocks.CLOCKS):
            left, right = (sum(p[j][i] for p in selected) for j in (1, 2))
            faster = sum(p[2][i] < p[1][i] for p in selected)
            lines.append(f"| {clock} | {left:.6f} | {right:.6f} | {right-left:+.6f} | {faster} |")
    if regressions:
        for row, old, new, _ in pairs:
            for name, a, b in zip(clocks.CLOCKS, old, new, strict=True):
                if b > a:
                    lines.append(f"{row['seq']} {row['profile']} {row['query']} {name} +{b-a}")
    return "\n".join(lines)


if __name__ == "__main__":
    print(report(regressions="--regressions" in sys.argv))
