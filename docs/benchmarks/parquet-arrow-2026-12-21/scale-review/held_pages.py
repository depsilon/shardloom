# SPDX-License-Identifier: Apache-2.0
"""Reconcile held join batches against their parent. Reads saved evidence only."""

import argparse
from decimal import Decimal
from fractions import Fraction
import hashlib
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent))
from workloads import percent
import handoff
from handoff import evidence

TRIAL = "held-probe-pages"
SOURCES = {"vortex": "Prepared", "direct-vortex": "Direct"}
FOCUS = {("scale", "join"): ("5M inner", 4_901_137),
         ("million", "full_outer_group"): ("1M full outer", 1_000_000)}
COUNTERS = ("source_batches_direct", "source_batches_declined", "match_batches", "match_rows",
            "validated_cells", "probe_filters_pushed")


def selected(name):
    base = evidence.HERE / name
    index = {}
    for path in ("observations.csv", "formats.csv"):
        for row in evidence.rows(base / path):
            if row["family"] == "joins" and row["format"] in SOURCES:
                key = handoff.identity(row)[:-1]
                evidence.check(key not in index, "duplicate join")
                index[key] = row
    for fmt in SOURCES:
        evidence.check(sum(k[2] == fmt for k in index) == 28, "missing join")
    return index


def pairs():
    baseline = evidence.read(evidence.HERE / "baseline.json")
    evidence.packet.verify(baseline)
    evidence.verify(TRIAL, baseline)
    left, right = map(selected, (evidence.STUDIES[TRIAL][0], TRIAL))
    evidence.check(left.keys() == right.keys(), "mismatched joins")
    for key in sorted(left):
        yield left[key], right[key]


def extract(root, row):
    fields, _ = handoff.verified_fields(root, row)

    def get(name):
        return evidence.packet.strict_json(fields[f"local_primitive_native_io_{name}_json"].encode())

    work, scans = get("join_work")["direct_aggregate"], get("file_scans")
    evidence.check(work["strategy"] == "exact_join_positions_in_original_update_order"
                   and work["chains_considered"] == 1 and not work["chains_declined_representation"]
                   and work["chains_declined_duplicates"] == int(row["query"] == "fanout_group")
                   and work["match_rows"] == work["aggregate_rows"], "changed join route")
    contracts, sources = scans["contracts"], scans["sources"]
    evidence.check([c["source"] for c in contracts] == [0, 1]
                   and [s["source"] for s in sources] == [0, 1]
                   and all(sorted(c["projected_columns"]) == sorted(c["output_columns"]) for c in contracts)
                   and sum(c["delivered_rows"] for c in contracts) == int(fields["relational_scan_rows_delivered"])
                   and int(fields["output_row_count"]) == int(row["rows"])
                   and int(fields["native_query_execution_nanos"]) == Decimal(row["current_engine_s"]) * 10**9,
                   "different source, output or clock")
    probe = sources[1]
    return dict(packet=handoff.identity(row)[-1],
                contracts=hashlib.sha256(json.dumps(contracts, sort_keys=True).encode()).hexdigest(),
                probe_bytes=probe["completed_read_bytes"], probe_reads=probe["completed_read_requests"],
                peak_reserved=int(fields["resident_peak_reserved_buffer_bytes"]),
                **{k: work[k] for k in COUNTERS})


def verify(saved):
    for rows, pair in zip(pairs(), saved, strict=True):
        for row, rec in zip(rows, pair, strict=True):
            evidence.check(rec["packet"] == handoff.identity(row)[-1]
                           and all(type(rec[k]) is int and rec[k] >= 0 for k in COUNTERS)
                           and all(type(rec[k]) is int and rec[k] > 0 for k in ("probe_bytes", "probe_reads", "peak_reserved"))
                           and rec["peak_reserved"] <= 2**31, "invalid held record")
        before, after = pair
        control = rows[0]["query"] == "fanout_group"
        evidence.check(all(before[k] == after[k] for k in ("contracts", *COUNTERS[1:])),
                       "different projection, filter, match or validation work")
        evidence.check(all((r["source_batches_declined"] > 0) == control
                           and (r["source_batches_direct"] == 0) == control for r in pair),
                       "changed duplicate handling")
        yield (*handoff.identity(rows[0])[:3], pair, [Decimal(r["current_engine_s"]) * 1000 for r in rows])


def render(saved):
    results = list(verify(saved))
    lines = ["| Join | Vortex | Parent ms | Trial ms | Change | Probe batches | Match frames | Validation obligations |",
             "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |"]
    for (profile, query), (label, matches) in FOCUS.items():
        for fmt, source in SOURCES.items():
            (_, _, _, (a, b), (x, y)), = [r for r in results if r[:3] == (profile, query, fmt)]
            evidence.check(a["match_rows"] == matches and a["validated_cells"] == matches * 13,
                           "different selected population")
            lines.append(f"| {label} | {source} | {x:.3f} | {y:.3f} | {percent(Fraction(y) / Fraction(x))} "
                         f"| {a['source_batches_direct']:,} → {b['source_batches_direct']:,} "
                         f"| {b['match_batches']:,} | {b['validated_cells']:,} |")
    lines += ["", "| Vortex | Joins | Fewer batches | Faster | Parent ms | Trial ms | Change |",
              "| --- | --- | ---: | ---: | ---: | ---: | ---: |"]
    for fmt, source in SOURCES.items():
        for control, label in ((False, "Unique or membership"), (True, "Duplicate control")):
            group = [r for r in results if r[2] == fmt and (r[1] == "fanout_group") == control]
            evidence.check(len(group) == (3 if control else 25), "missing controls")
            fewer = sum(a["source_batches_direct"] > b["source_batches_direct"] for _, _, _, (a, b), _ in group)
            faster = sum(x > y for _, _, _, _, (x, y) in group)
            x, y = map(sum, zip(*(r[-1] for r in group), strict=True))
            lines.append(f"| {source} | {label} | {fewer}/{len(group)} | {faster}/{len(group)} | {x:.3f} | {y:.3f} "
                         f"| {percent(Fraction(y) / Fraction(x))} |")
    lines += ["", "| Join | Vortex | Probe reads | Probe bytes | Peak reserved bytes, whole query |",
              "| --- | --- | ---: | ---: | ---: |"]
    for (profile, query), (label, _) in FOCUS.items():
        for fmt, source in SOURCES.items():
            (_, _, _, pair, _), = [r for r in results if r[:3] == (profile, query, fmt)]
            changes = [" → ".join(f"{r[k]:,}" for r in pair) for k in ("probe_reads", "probe_bytes", "peak_reserved")]
            lines.append(f"| {label} | {source} | " + " | ".join(changes) + " |")
    return "\n".join(lines)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--extract", type=Path, nargs=2, metavar=("PARENT", "TRIAL"))
    roots = parser.parse_args().extract
    if roots:
        saved = [[extract(root, row) for root, row in zip(roots, rows, strict=True)] for rows in pairs()]
        render(saved)
        print(json.dumps(saved, sort_keys=True, indent=2))
    else:
        path = evidence.HERE / TRIAL / "joins.json"
        evidence.check(evidence.sha(path) == "028c93133f015ab8e2d98405e192cb495f20a61ec8927b052385264e221435df", "changed join extraction")
        print(render(evidence.read(path)))
