# SPDX-License-Identifier: Apache-2.0
"""Verify reader-only trials that preserve the retained parent's exact reader work."""
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "first-use"))
import verify_first_use as baseline
from verify_inputs import clocks, formats
from verify_scoped import compare_reader as compare, retained_reader

PARENT = baseline.HERE / "report-owners"


def verified(*, avro_bytes=False):
    totals, _, original = baseline.verified(report_owners=True)
    main = [r for r, _, _ in original]
    parent = json.loads(formats.checked(PARENT / "runs.json", baseline.BOUNDARY_RUNS))["candidate"]
    seen = {r["current_packet_sha256"] for r in main}

    def saved(name):
        return formats.rows(PARENT / "candidate" / name, parent["files"][name])

    fresh, pairs = retained_reader("csv", main, parent, saved, seen)
    if fresh[5] >= totals["csv"][5] or fresh[1] <= totals["csv"][1]:
        raise ValueError("expected lower CSV workflow with higher engine time")
    totals["csv"] = fresh
    if avro_bytes:
        fresh, pairs = retained_reader("avro", main, parent, saved, seen)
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
