# SPDX-License-Identifier: Apache-2.0
"""Locate work across the saved workloads. Runs no queries and uses no rival clock."""

from collections import Counter
from decimal import Decimal
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parent)]
import handoff
import verify_trials as evidence

STUDY = "ranked-key-sweep"
FAMILIES = ("joins", "grouped_aggregation", "windows", "ordering")
TEXT = ("string_filter", "string_distinct", "top_k")


def families(cases, extras):
    lines = [
        "| Population | Engine s | Joins | Grouped aggregation | Windows | Ordering | Remaining |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]

    def row(title, inputs, expected):
        evidence.check(len(inputs) == expected, f"incomplete {title}")
        totals = Counter()
        for r in inputs:
            totals[r["family"]] += Decimal(r["current_engine_s"])
        total = totals.total()
        shares = [totals[k] for k in FAMILIES]
        shares.append(total - sum(shares))
        parts = " | ".join(f"{100 * v / total:.1f}%" for v in shares)
        lines.append(f"| {title} ({expected}) | {total:.3f} | {parts} |")

    row("Decision", cases, 489)
    lines += ["", "| Same requests | Engine s | Joins | Grouped aggregation | Windows | Ordering | Remaining |",
              lines[1]]
    aligned = [r for r in cases if r["role"] != "interface"] + extras
    shapes = []
    profiles = (("scale", "join"), ("million", "full_outer_group"),
                ("scale", "top_k"), ("scale", "high_cardinality_group"))
    matrix = ["| Selected engine ms | Scale join | Million full outer group | Scale Top-K | Scale high-cardinality group |",
              "| --- | ---: | ---: | ---: | ---: |"]
    for key, name in (("parquet", "Parquet"), ("arrow-ipc", "IPC"), ("vortex", "Prepared Vortex"),
                      ("direct-vortex", "Direct Vortex"), ("orc", "ORC")):
        group = [r for r in aligned if r["format"] == key]
        row(name, group, 159)
        cells = []
        for profile, query in profiles:
            item, = [r for r in group if (r["profile"], r["query"]) == (profile, query)]
            cells.append(f"{1000 * Decimal(item['current_engine_s']):.3f}")
        matrix.append(f"| {name} | " + " | ".join(cells) + " |")
        shapes.append(Counter((r["profile"], r["family"], r["query"], r["surface"], r["rows"])
                              for r in group))
    evidence.check(all(s == shapes[0] for s in shapes[1:]), "different request populations")
    return lines + [""] + matrix


def scale(work, counters):
    lines = [
        "| Parquet rows | Engine ms, all 13 | Engine ms, three text queries | Engine share | Data bytes read, text / all | Intake bytes copied, text / all |",
        "| --- | ---: | ---: | ---: | ---: | ---: |",
    ]
    top = ["| Top 100 | Input batches | Prefix batches | Validated rows | Detached rows | Prefix payload bytes copied |",
           "| --- | ---: | ---: | ---: | ---: | ---: |"]
    for size in ("1000000", "5000000"):
        values = {r["query"]: r for r in work if r["input_rows"] == size and r["build"] == "candidate"}
        evidence.check(len(values) == 13 and set(TEXT) <= values.keys(), "missing scale rows")
        subset = counters[size]["queries"]
        for q, saved in subset.items():
            for field in ("native_input_columnar_buffer_bytes_copied", "native_input_ordering_prefix_rows_validated"):
                if field in saved:
                    evidence.check(int(values[q][field]) == saved[field], "wrong work counters")

        def sums(field):
            counts = {q: int(r[field]) for q, r in values.items()}
            evidence.check(min(counts.values()) >= 0, "negative work counter")
            return sum(counts[q] for q in TEXT), sum(counts.values())

        time, total = sums("native_query_execution_nanos")
        data, reads = sums("native_source_demand_data_read_bytes")
        copies, intake = sums("native_input_columnar_buffer_bytes_copied")
        label = f"{int(size) // 10**6}M"
        lines.append(f"| {label} | {total / 1e6:.3f} | {time / 1e6:.3f} | {100 * time / total:.1f}% "
                     f"| {data:,} / {reads:,} | {copies:,} / {intake:,} |")
        r = subset["top_k"]
        fields = ["batches", "ordering_prefix_batches", "ordering_prefix_rows_validated",
                  "ordering_rows_detached", "ordering_payload_buffer_bytes_copied"]
        evidence.check(r["native_input_ordering_prefix_rows_validated"] == int(size), "partial order validation")
        counts = " | ".join(f"{r['native_input_' + k]:,}" for k in fields)
        top.append(f"| {label} | {counts} |")
    return lines + [""] + top


def handoffs():
    path = HERE / "handoff.json"
    evidence.check(evidence.sha(path) == "668644080118360a859c8854ec0ef4ca02babb29ce0364a4741c098afb8c2703",
                   "different handoff extraction")
    items = evidence.read(path)
    handoff.verify(items)
    names = ("Parquet", "IPC", "Prepared Vortex", "Direct Vortex", "ORC")
    lines = ["| Scale join | Scan rows delivered | Source / operator workers | Output rows | Native peak MiB | Child peak RSS MiB | Grouping child peak RSS MiB |",
             "| --- | ---: | ---: | ---: | ---: | ---: | ---: |"]
    for fmt, name in zip(handoff.FORMATS, names, strict=True):
        join, outer, top, group = [r for r in items if r["format"] == fmt]
        for item in (join, outer, top, group):
            evidence.check(item["output_row_count"] > 0, "missing result")
        workers = f"{join['native_relational_source_workers']} / {join['native_relational_operator_workers']}"
        lines.append(f"| {name} | {join['relational_scan_rows_delivered']:,} | {workers} | {join['output_row_count']} "
                     f"| {join['resident_peak_reserved_buffer_bytes'] / 2**20:.1f} "
                     f"| {join['native_peak_rss_bytes'] / 2**20:.1f} | {group['native_peak_rss_bytes'] / 2**20:.1f} |")
    return lines

def render():
    folder = evidence.HERE / STUDY
    baseline = evidence.read(evidence.HERE / "baseline.json")
    evidence.packet.verify(baseline)
    evidence.verify(STUDY, baseline)
    evidence.check(evidence.sha(folder / "runs.json") == "de9e5affdf3d397aedfe62ee8d59d53e0d1b6e1104d5e64644bd17631fa0de0b",
                   "different study")
    lines = families(evidence.rows(folder / "observations.csv"), evidence.rows(folder / "formats.csv"))
    counters = HERE / "counters.json"
    evidence.check(evidence.sha(counters) == "6eb2bee6541719f42ed4078f57437b8982858b16d946bbda3f598c7c609c8e75",
                   "different raw extraction")
    counter = evidence.read(counters)[STUDY]
    packet = evidence.read(folder / "scale.json")
    for size in ("1000000", "5000000"):
        results = packet["results"][size]["ShardLoom"]
        order = next(r["fields"] for r in results if r["query"] == "top_k")
        observed = counter[size]["queries"]["top_k"]
        for key in ("native_input_ordering_prefix_batches", "native_input_ordering_prefix_rows_validated"):
            evidence.check(int(order[key]) == observed[key], "ordering record differs")
    return "\n".join(lines + [""] + handoffs() + [""] + scale(evidence.rows(folder / "work.csv"), counter))


if __name__ == "__main__":
    print(render())
