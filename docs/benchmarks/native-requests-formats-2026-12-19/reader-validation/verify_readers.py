# SPDX-License-Identifier: Apache-2.0
"""Verify reader-only trials that preserve the retained parent's exact reader work."""
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "first-use"))
import verify_first_use as baseline
from verify_inputs import clocks, formats, index
from verify_scoped import check_files, check_trace, validate_pair

PARENT = baseline.HERE / "report-owners"
CALENDAR = "e935615756c831e4674b2d55e2b2e56f86cabae4a8a58964ac7bb4e6a6c368e9"
AVRO_BYTES = "a72faab56550ac351407e66a935aaed84dd43866b36b4bea2f84141b81c99d1a"


def compare(kind, before, after, lanes, trace):
    check_trace(kind, trace, before, lanes)
    check_trace(kind, trace, after, lanes)
    pairs = []
    for old, new in zip(before, after, strict=True):
        if any(old[k] != new[k] for k in ("seq", "profile", "query", "family", "surface", "rows")):
            raise ValueError("changed request or output row count")
        pairs.append((new, clocks.phases(old, old), clocks.phases(new, new)))
    return pairs


def trial(kind, folder, digest, trace_file, main, parent, seen):
    pair = json.loads(formats.checked(folder / "verified.json", digest))
    run = json.loads(formats.checked(folder / "run.json", pair["manifest"]))
    validate_pair(pair, run, parent, kind)
    if pair["trace"] != pair["prior_trace"]:
        raise ValueError("different reader counters or workers")
    trace = formats.rows(trace_file, pair["trace"])

    def saved(name):
        return formats.rows(PARENT / "candidate" / name, parent["files"][name])

    sources = index(saved("sources.csv"), "format", "profile", "table")
    files = formats.rows(folder / "sources.csv", run["sources"])
    check_files(kind, files, sources)
    recipe = json.loads(formats.checked(clocks.ROOT / "native-requests-2026-12-13/requests.json",
                                        clocks.DECLARATIONS))
    formats.validate_sources([r for r in sources.values() if r["format"] != kind] + files, recipe)

    prior = saved("formats.csv")
    new = formats.rows(folder / "observations.csv", run["observations"])
    seen.update(r["packet_sha256"] for r in prior)
    if any(r["packet_sha256"] in seen for r in new):
        raise ValueError("reused observation")
    seen.update(r["packet_sha256"] for r in new)
    all_inputs = [r for r in prior if r["format"] != kind] + new
    fresh = formats.validate_requests(main, all_inputs, denied=None)[kind]
    old = [r for r in prior if r["format"] == kind]
    lanes = [r for r in saved("source-workers.csv") if r["format"] == kind]
    return fresh, compare(kind, old, new, lanes, trace)


def verified(*, avro_bytes=False):
    totals, _, original = baseline.verified(report_owners=True)
    main = [r for r, _, _ in original]
    parent = json.loads(formats.checked(PARENT / "runs.json", baseline.BOUNDARY_RUNS))["candidate"]
    seen = {r["current_packet_sha256"] for r in main}
    fresh, pairs = trial("csv", HERE / "calendar", CALENDAR,
                         HERE.parent / "declared-pages/branches/reader.csv", main, parent, seen)
    if fresh[5] >= totals["csv"][5] or fresh[1] <= totals["csv"][1]:
        raise ValueError("expected lower CSV workflow with higher engine time")
    totals["csv"] = fresh
    if avro_bytes:
        fresh, pairs = trial("avro", HERE / "avro-bytes", AVRO_BYTES,
                             HERE.parent / "avro-buffer/candidate/reader.csv", main, parent, seen)
        if any(fresh[i] >= totals["avro"][i] for i in (1, 3, 5)):
            raise ValueError("expected lower Avro engine, collection and workflow totals")
        totals["avro"] = fresh
    return totals, pairs


def report(*, regressions=False, avro_bytes=False):
    totals, pairs = verified(avro_bytes=avro_bytes)
    lines = [clocks.table(totals, columns=formats.COLUMNS)]
    for name in ("All", "small", "shuffled", "million", "scale"):
        rows = [p for p in pairs if name == "All" or p[0]["profile"] == name]
        lines.extend(["", f"### {name} ({len(rows)})", "", "| Clock | Prior | Trial | Change | Lower on |",
                      "| --- | ---: | ---: | ---: | ---: |"])
        for i, clock in enumerate(clocks.CLOCKS):
            old, new = (sum(p[j][i] for p in rows) for j in (1, 2))
            faster = sum(p[2][i] < p[1][i] for p in rows)
            lines.append(f"| {clock} | {old:.6f} | {new:.6f} | {new-old:+.6f} | {faster} |")
    if regressions:
        for row, old, new in pairs:
            for name, a, b in zip(clocks.CLOCKS, old, new, strict=True):
                if b > a:
                    lines.append(f"{row['seq']} {row['profile']} {row['query']} {name} +{b-a}")
    return "\n".join(lines)


if __name__ == "__main__":
    print(report(regressions="--regressions" in sys.argv, avro_bytes="--avro-bytes" in sys.argv))
