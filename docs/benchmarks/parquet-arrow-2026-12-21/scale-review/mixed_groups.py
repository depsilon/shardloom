# SPDX-License-Identifier: Apache-2.0
"""Check the eight mixed-key requests against their exact saved parent packets."""

import argparse
from decimal import Decimal
from fractions import Fraction
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent))
from workloads import percent
import handoff
from handoff import evidence

TRIAL = "mixed-group-intake"
SIZES = {"small": 4097, "shuffled": 100003, "million": 1000000, "scale": 5000000}
QUERIES = {"distinct": "DISTINCT", "multikey_group": "SUM"}
FIELDS = {
    "rows": "source_demand_rows_decoded",
    "copied": "input_columnar_buffer_bytes_copied",
    "retained": "source_coverage_retained_bytes",
    "reused": "source_coverage_field_rows",
    "partial": "input_parquet_aggregate_partial_groups_emitted",
    "final": "input_parquet_aggregate_final_groups",
    "read": "source_demand_data_read_bytes",
}


def selected(name):
    index = {}
    for row in evidence.rows(evidence.HERE / name / "observations.csv"):
        if row["format"] == "parquet" and row["query"] in QUERIES:
            key = row["profile"], row["query"]
            evidence.check(key not in index and row["role"] == "matched"
                           and row["surface"] == "dataframe", "wrong mixed request")
            index[key] = row
    evidence.check(set(index) == {(p, q) for p in SIZES for q in QUERIES}, "mixed coverage")
    return index


def pairs():
    baseline = evidence.read(evidence.HERE / "baseline.json")
    evidence.packet.verify(baseline)
    evidence.verify(TRIAL, baseline)
    left, right = map(selected, (evidence.STUDIES[TRIAL][0], TRIAL))
    for profile in SIZES:
        for query in QUERIES:
            a, b = left[profile, query], right[profile, query]
            evidence.check(handoff.identity(a)[:-1] == handoff.identity(b)[:-1]
                           and a["rows"] == b["rows"], "different request or output")
            yield a, b


def extract(root, row):
    fields, _ = handoff.verified_fields(root, row)
    evidence.check(int(fields["output_row_count"]) == int(row["rows"])
                   and int(fields["native_query_execution_nanos"]) == Decimal(row["current_engine_s"]) * 10**9,
                   "different output or clock")
    return dict(packet=handoff.identity(row)[-1],
                **{k: int(fields["native_" + field]) for k, field in FIELDS.items()})


def render(saved):
    lines = ["| Rows | Operation | Parent ms | Trial ms | Change | Data bytes | Partial / final groups | Copied bytes | Retained coverage bytes |",
             "| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
    totals = {q: [Decimal(0), Decimal(0)] for q in QUERIES}
    for rows, pair in zip(pairs(), saved, strict=True):
        profile, query = rows[0]["profile"], rows[0]["query"]
        for row, rec in zip(rows, pair, strict=True):
            evidence.check(rec["packet"] == handoff.identity(row)[-1]
                           and all(type(rec[k]) is int and rec[k] >= 0 for k in FIELDS)
                           and rec["rows"] == SIZES[profile] and rec["read"] > 0 and not rec["reused"],
                           "wrong packet, counts or source population")
        a, b = pair
        evidence.check(all(a[k] == b[k] for k in ("read", "partial", "final"))
                       and a["retained"] > 0 and b["retained"] == 0, "different reduction or coverage")
        x, y = [Decimal(row["current_engine_s"]) * 1000 for row in rows]
        totals[query][0] += x
        totals[query][1] += y
        groups = f"{a['partial']:,} / {a['final']:,}" if a["partial"] else "No partials"
        lines.append(f"| {a['rows']:,} | {QUERIES[query]} | {x:.3f} | {y:.3f} | {percent(Fraction(y) / Fraction(x))} "
                     f"| {a['read']:,} | {groups} | {a['copied']:,} → {b['copied']:,} "
                     f"| {a['retained']:,} → {b['retained']:,} |")
    lines.extend(["", "| Operation | Parent ms | Trial ms | Change |",
                  "| --- | ---: | ---: | ---: |"])
    summary = {QUERIES[q]: totals[q] for q in QUERIES}
    summary["All eight"] = [sum(column) for column in zip(*totals.values(), strict=True)]
    for label, (x, y) in summary.items():
        lines.append(f"| {label} | {x:.3f} | {y:.3f} | {percent(Fraction(y) / Fraction(x))} |")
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
        path = evidence.HERE / TRIAL / "groups.json"
        evidence.check(evidence.sha(path) == "6a96e5b93a9c53eeaba7d86fd7f181dad7a46fea6b550473bff0b35cbdec2835", "changed mixed-key extraction")
        print(render(evidence.read(path)))
