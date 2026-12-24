# SPDX-License-Identifier: Apache-2.0
"""Rank work by the measured workflow gap. No worker or query imports this module."""

from __future__ import annotations

from collections import defaultdict

from query_surface.overall_workload.packet import eligible, family, key

# One primary investigation per statement in the frozen replay. These labels
# partition whole workflow clocks. No SQL or execution plan depends on them.
REPEATED = "Repeated inputs and subqueries"
SELECTIVE = "Selective joins and late payloads"
DIRECT = "Direct joins, outer joins and fanout"
GROUPS = "Grouping and DISTINCT"
REDUCTIONS = "Decimal and conditional reductions"
TPC_H = {
    REPEATED: (2, 4, 11, 15, 17, 18, 20, 21, 22),
    SELECTIVE: (3, 5, 7, 8, 9, 10, 14, 19),
    DIRECT: (13,),
    GROUPS: (16,),
    REDUCTIONS: (1, 6, 12),
}


def focus(case):
    group = family(case)
    if group == "TPC-H":
        matches = [label for label, numbers in TPC_H.items()
                   for number in numbers if case["case"] == f"q{number:02}"]
        if len(matches) != 1:
            raise ValueError("expected exactly one investigation per TPC-H statement")
        return matches[0]
    if group == "Joins":
        return SELECTIVE if case["case"] in ("star_group", "attribute_filter") else DIRECT
    if group in ("Grouping", "Distinct"):
        return GROUPS
    if group in ("Lookups", "Filters"):
        return "Lookups and filters"
    return group


def fastest(case, rows):
    """The constrained cases have no equivalent Polars memory ceiling."""
    times = [(rows[name]["sql_to_arrow_ns"], name) for name in eligible(case)
             if rows[name]["status"] == "pass"]
    return min(times) if times else (None, None)


def ranked(common, runs):
    """Partition verified common answers, including cases ShardLoom won."""
    groups = defaultdict(list)
    observed = set()
    for case in common:
        k = key(case)
        if k in observed:
            raise ValueError("duplicate workflow in gap comparison")
        observed.add(k)
        rows = {engine: run["rows"][k] for engine, run in runs.items()}
        if any(row["status"] != "pass" for row in rows.values()):
            raise ValueError("gap comparison requires common correct answers")
        reference, _ = fastest(case, rows)
        current = rows["ShardLoom"]["sql_to_arrow_ns"]
        groups[focus(case)].append((current, reference))
    totals = []
    for label, pairs in groups.items():
        elapsed = sum(pair[0] for pair in pairs)
        reference = sum(pair[1] for pair in pairs)
        totals.append((label, len(pairs), elapsed, reference, elapsed - reference))
    return sorted(totals, key=lambda row: (-row[-1], row[0]))


def breakdown(common, runs):
    groups = ranked(common, runs)
    total = sum(row[-1] for row in groups)
    lines = ["", "## Where to investigate first", "",
             "Each common answer contributes one Parquet workflow. The reference is the fastest",
             "eligible local rival on that request. The 256 MiB cases compare with DuckDB and",
             "DataFusion only. Negative gaps count toward the net total. These are whole-query",
             "differences, so a large gap calls for investigation and does not predict the gain.", "",
             "| Shared work to investigate | Calls | ShardLoom, s | Reference, s | Net gap, s | Share of gap |",
             "| --- | ---: | ---: | ---: | ---: | ---: |"]
    for label, count, elapsed, reference, gap in groups:
        share = f"{gap / total:.1%}" if total > 0 else "—"
        lines.append(f"| {label} | {count} | {elapsed / 1e9:.6f} | {reference / 1e9:.6f} | "
                     f"{gap / 1e9:.6f} | {share} |")
    current = sum(row[2] for row in groups)
    best = sum(row[3] for row in groups)
    share = "100.0%" if total > 0 else "—"
    lines.append(f"| **All common answers** | {len(common)} | {current / 1e9:.6f} | {best / 1e9:.6f} | "
                 f"{total / 1e9:.6f} | {share} |")
    return lines
