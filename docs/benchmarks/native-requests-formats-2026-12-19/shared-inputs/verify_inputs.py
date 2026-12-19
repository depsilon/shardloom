# SPDX-License-Identifier: Apache-2.0
"""Reconcile both complete 1,125-request builds offline, including every slower request."""
from collections import Counter
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import verify as formats
from verify import clocks

RUNS = "389eeeb31ba1f948566bdc4872fe2f5f0698e6800afebc3260a7e15448e414c7"
KEYS = ("seq", "format", "query", "profile", "family", "surface", "rows")
CONTROLS = "interface"


def index(items, *keys):
    result = {tuple(x[k] for k in keys): x for x in items}
    if len(result) != len(items):
        raise ValueError("duplicate observation")
    return result


def check_work(main, extra, workers, work, recipe):
    by_slot = index(extra, "format", "seq")
    lanes = index(workers, "format", "seq")
    if (set(lanes) != {k for k in by_slot if k[0] != "direct-vortex"}
            or any(int(row["source_workers"]) not in range(3) for row in workers)):
        raise ValueError("source worker coverage or limit differs")
    pairs = index(work, "format", "seq")
    for x in main:
        if x["role"] != "prepared" or x["query"] not in ("join", "top_k"):
            continue
        slot = x["seq"]
        direct = by_slot["direct-vortex", slot]
        left, right = (pairs.pop((fmt, slot)) for fmt in ("vortex", "direct-vortex"))
        if (any(r[k] != x[k] for r in (left, right) for k in ("query", "profile", "rows"))
                or left["case_identity"] != right["case_identity"] or not formats.valid_sha(left["case_identity"])
                or right["peak_reserved_bytes"] != direct["peak_reserved_bytes"]
                or any(not 0 < int(r["peak_reserved_bytes"]) <= 2**31 for r in (left, right))):
            raise ValueError("native source counters do not match the requests")
        if x["query"] == "top_k":
            fact = recipe["profiles"][x["profile"]]["spec"]["fact_rows"]
            if any(int(r["validated_rows"]) != fact or int(r["rows_detached"]) < int(x["rows"])
                   or int(r["prefix_batches"]) <= 0 for r in (left, right)):
                raise ValueError("ranked payload coverage differs")
        elif any(left[k] != right[k] or int(left[k]) <= 0 for k in ("match_rows", "validated_cells")):
            raise ValueError("join work differs")
    if len(work) != 16 or pairs:
        raise ValueError("unexpected native counters")


def load(side, run, recipe, baseline, polars):
    def rows(name):
        return formats.rows(HERE / side / name, run["files"][name])

    if (run["attempts"] != 1125 or run["passed"] != 1125 or run["native_no_fallback"] != 1125
            or run["controls"] != 212 or run["workers"] != 2 or run["two_gib_limit"] is not True
            or run["timeout_seconds"] != 120 or run["new_polars"] != 0 or run["reused_polars"] != 318
            or run["sources"] != run["files"]["sources.csv"]):
        raise ValueError("incomplete or incompatible receipt")
    sources = rows("sources.csv")
    formats.validate_sources(sources, recipe)
    main, public, extra = rows("observations.csv"), rows("public-clocks.csv"), rows("formats.csv")
    for row, expected in zip(main, baseline, strict=True):
        if any(row[k] != expected[k] for k in (*KEYS, "role", "polars_saved_seq", "polars_collect_s")):
            raise ValueError("original schedule or comparator differs")
    totals = clocks.compare(main, public, polars)
    totals.update(formats.validate_requests(main, extra, denied=None))
    check_work(main, extra, rows("source-workers.csv"), rows("vortex.csv"), recipe)
    phases = {}
    for row, timing in zip(main, public, strict=True):
        fmt = CONTROLS if row["role"] == CONTROLS else row["format"]
        phases[fmt, row["seq"]] = clocks.phases(row, timing)
    for row in extra:
        phases[row["format"], row["seq"]] = clocks.phases(row, row)
    hashes = [r["current_packet_sha256"] for r in main] + [r["packet_sha256"] for r in extra]
    if len(phases) != 1125 or len(set(hashes)) != 1125 or not all(map(formats.valid_sha, hashes)):
        raise ValueError("missing or duplicated native packet")
    return main, public, totals, phases, index(sources, "format", "profile", "table"), set(hashes)


def report():
    runs = json.loads(formats.checked(HERE / "runs.json", RUNS))
    old, new = runs["parent"], runs["candidate"]
    if (old["tree"] == new["tree"] or old["writers"] != new["writers"]
            or old["answer_digest"] != new["answer_digest"] or not formats.valid_sha(new["answer_digest"])
            or any(old["runtime"][k] == new["runtime"][k] for k in ("binary", "library"))):
        raise ValueError("runtime, writer or typed answer identity differs")
    recipe = json.loads(formats.checked(clocks.ROOT / "native-requests-2026-12-13/requests.json",
                                        clocks.DECLARATIONS))
    baseline = formats.rows(formats.BASE / "observations.csv", formats.BASE_OBSERVATIONS)
    partners = formats.rows(clocks.SAVED / "lifecycle.csv", clocks.POLARS_LIFECYCLE)
    left, before, prior, a, sources, old_hashes = load("parent", old, recipe, baseline, partners)
    right, after, current, b, fresh, new_hashes = load("candidate", new, recipe, baseline, partners)
    paired = clocks.paired_changes(left, before, right, after)
    changed = Counter(k[0] for k, row in sources.items() if row["sha256"] != fresh[k]["sha256"])
    if (changed != {"direct-vortex": 12} or old_hashes & new_hashes or a.keys() != b.keys()
            or any(prior[k] != current[k] for k in ("polars-parquet", "polars-arrow-ipc"))):
        raise ValueError("unexpected source change, packet reuse or workload mismatch")
    print(clocks.table(current, columns=formats.COLUMNS))
    print("\nAll paired requests, including interface controls")
    for i, label in enumerate(clocks.CLOCKS):
        first = sum(x[i] for x in a.values())
        last = sum(x[i] for x in b.values())
        slower = sorted(((b[k][i] - a[k][i], k) for k in b if b[k][i] > a[k][i]), reverse=True)
        faster = sum(b[k][i] < a[k][i] for k in b)
        print(f"{label}  {first:.6f} → {last:.6f}   {faster} faster   {len(slower)} slower")
        if "--regressions" in sys.argv:
            for delta, (fmt, seq) in slower:
                print(f"  {fmt} {seq} +{delta}")
    for name, group in paired.items():
        print(f"{name} ({group.count})   engine {group.delta[1]:+.6f}   workflow {group.delta[5]:+.6f}")
    if paired["all"].delta[5] >= 0 or any(sum(r[i] for r in b.values()) >= sum(r[i] for r in a.values())
                                         for i in (1, 5)):
        raise ValueError("the measured disposition does not reconcile")
    for fmt in formats.COLUMNS:
        if fmt.startswith("polars-"):
            continue
        print(f"{fmt}   engine {prior[fmt][1]:.6f} → {current[fmt][1]:.6f}"
              f"   workflow {prior[fmt][5]:.6f} → {current[fmt][5]:.6f}")
    for name in ("top_k", "join"):
        slots = [r["seq"] for r in right if r["role"] == "prepared" and r["query"] == name]
        if len(slots) != 4:
            raise ValueError("expected four problem sizes")
        for kind in ("direct-vortex", "vortex"):
            values = [sum(run[kind, seq][1] for seq in slots) for run in (a, b)]
            print(f"{kind} {name}   engine {values[0]:.9f} → {values[1]:.9f}")


if __name__ == "__main__":
    report()
