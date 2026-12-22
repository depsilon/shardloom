# SPDX-License-Identifier: Apache-2.0
"""Decompose an existing SQL-to-Arrow result. Never starts a benchmark."""

import argparse
from math import fsum, log
from pathlib import Path
from statistics import geometric_mean
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
import verify_trials as evidence

SIZES = ("1000000", "5000000")
TEXT = ("string_filter", "top_k", "string_distinct")
CONTROLS = ("selective_filter", "broad_filter", "inner_join")


def reconcile(study):
    base = evidence.read(evidence.HERE / "baseline.json")
    evidence.packet.verify(base)
    folder = evidence.HERE / study
    _, trial = evidence.load(folder, base)
    engines = base["engines"]
    times = {}
    work = {}
    for size in SIZES:
        rows = trial["results"][size]["ShardLoom"]
        native = {r["query"]: int(r["fields"]["native_query_execution_nanos"]) for r in rows}
        work[size] = {r["query"]: r for r in evidence.rows(folder / "work.csv")
                      if r["build"] == "candidate" and r["input_rows"] == size}
        evidence.check(len(native) == 13 and native == {
            q: int(r["native_query_execution_nanos"]) for q, r in work[size].items()
        }, "engine receipts do not match the selected build")
        opponents = base["results"][size]
        times[size] = {
            r["query"]: [r["sql_to_arrow_ns"]] +
            [opponents[e][i]["sql_to_arrow_ns"] for e in engines[1:]]
            for i, r in enumerate(rows)
        }
    return times, work


def contributions(times):
    small, large = (times[size] for size in SIZES)
    records = {}
    for query in small:
        (first, *r1), (second, *r5) = small[query], large[query]
        before, after = first - min(r1), second - min(r5)
        growth = log(second / min(r5)) - log(first / min(r1))
        records[query] = (before, after, after - before, growth)
    added = sum(r[2] for r in records.values())
    widening = fsum(r[3] for r in records.values())
    if not added or not widening:
        raise ValueError("share of zero change is undefined")
    return sorted(((q, a, b, dt, 100 * dt / added, 100 * dl / widening)
                   for q, (a, b, dt, dl) in records.items()), key=lambda row: -row[3])


def ratios(times, queries):
    return [geometric_mean(times[size][q][0] / min(times[size][q][1:]) for q in queries)
            for size in SIZES]


def change_table(times):
    one, five = (times[s] for s in SIZES)
    keys = list(one)[1:-1]
    evidence.check(len(keys) == 11 and list(one)[0] == "scan_sum" and list(one)[-1] == "window",
                   "first-use or bounded control changed")
    rates = {q: [(b - a) / 4e6 for a, b in zip(one[q], five[q], strict=True)] for q in keys}
    lines = ["| SQL through Arrow, ns per added row | ShardLoom | Polars | DuckDB | DataFusion |",
             "| --- | ---: | ---: | ---: | ---: |"]

    def line(label, values):
        lines.append(f"| {label} | " + " | ".join(f"{v:.2f}" for v in values) + " |")

    for q in sorted(keys, key=lambda q: -rates[q][0]):
        line(q, rates[q])
    for title, group in (("Three text-bearing queries", TEXT), ("Three numeric controls", CONTROLS),
                         ("All 11", keys)):
        line(f"**{title}**", [fsum(rates[q][j] for q in group) for j in range(4)])
    return "\n".join(lines)


def render(study):
    times, work = reconcile(study)
    cases = list(times[SIZES[0]])
    records = contributions(times)
    lines = [
        "| Query | 1M gap ms | 5M gap ms | Added ms | Share of added ms | Share of ratio growth |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    for q, a, b, dt, absolute, relative in records:
        lines.append(f"| {q} | {a/1e6:.3f} | {b/1e6:.3f} | {dt/1e6:.3f} | {absolute:.1f}% | {relative:.1f}% |")
    for label, included in (("Three text-bearing queries", TEXT), ("All", cases)):
        a, b, dt, absolute, relative = (fsum(r[i] for r in records if r[0] in included) for i in range(1, 6))
        lines.append(f"| **{label}** | {a/1e6:.3f} | {b/1e6:.3f} | {dt/1e6:.3f} | {absolute:.1f}% | {relative:.1f}% |")
    lines += ["", "| Comparison | 1M | 5M |", "| --- | ---: | ---: |"]
    for label, group in [
        ("All 13", cases),
        ("Excluding the first scan and fixed window", cases[1:-1]),
        ("Also excluding the three text-bearing cases", [q for q in cases[1:-1] if q not in TEXT]),
        ("Selective and broad filters plus inner join", CONTROLS),
    ]:
        first, second = ratios(times, group)
        lines.append(f"| {label} | {first:.3f}× | {second:.3f}× |")
    if study == "ranked-key-sweep":
        for rows in work.values():
            for q in CONTROLS:
                evidence.check(all(int(rows[q][field]) == 0 for field in (
                    "native_source_coverage_field_rows", "native_input_columnar_buffer_bytes_copied"
                )), "control acquired coverage or copied intake buffers")
    return "\n".join([*lines, "", change_table(times)])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--study", choices=evidence.STUDIES, default="ranked-key-sweep")
    args = parser.parse_args()
    print(render(args.study))
