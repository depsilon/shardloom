# SPDX-License-Identifier: Apache-2.0
"""Compare saved runs within the same clock and workload, without running any queries."""

from decimal import Decimal
from fractions import Fraction
from math import prod
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
import verify_trials as evidence

HISTORICAL = ("window-partition-histogram", "borrowed-text-predicate",
              "exact-source-intervals", "ordered-page-cutoff", "dictionary-consumption")
PUBLIC = (("all489", "workflow_s"), ("1000000", "sql_to_arrow_ns"), ("5000000", "sql_to_arrow_ns"))
ENGINE = (("all489", "current_engine_s"), ("1000000", "engine_ns"), ("5000000", "engine_ns"))


def ratios(totals, clocks):
    result = []
    for group, metric in clocks:
        a, b = (Fraction(totals[build][group][metric]) for build in ("parent", "candidate"))
        evidence.check(a > 0 and b > 0, "missing positive clock")
        result.append(b / a)
    return result


def percent(value):
    ratio = Decimal(value.numerator) / value.denominator
    return f"{(ratio - 1) * 100:+.2f}%"


def columns(totals, clocks):
    values = ratios(totals, clocks)
    product = prod(values)
    mean = (Decimal(product.numerator) / product.denominator) ** (Decimal(1) / 3)
    return " | ".join([*(percent(x) for x in values), percent(Fraction(mean))])


def improved(totals):
    # Use exact ratios so a near tie cannot be decided by rounded percentages.
    return prod(ratios(totals, PUBLIC)) < 1


def query_changes(study, queries):
    """Report each selected query against its immediate parent, on the engine clock."""
    baseline = evidence.read(evidence.HERE / "baseline.json")
    evidence.packet.verify(baseline)
    evidence.verify(study, baseline)
    rows = evidence.rows(evidence.HERE / study / "work.csv")
    times = {(row["query"], int(row["input_rows"]), row["build"]):
             int(row["native_query_execution_nanos"]) for row in rows}
    evidence.check(len(times) == len(rows), "duplicate query observation")
    lines = ["| Query | Rows | Parent ms | Trial ms | Change | Parent ÷ trial |",
             "| --- | ---: | ---: | ---: | ---: | ---: |"]
    for query in queries:
        for size in sorted(evidence.packet.ROWS, reverse=True):
            a, b = (times[query, int(size), build] for build in ("parent", "candidate"))
            evidence.check(a > 0 and b > 0, "missing positive engine time")
            lines.append(f"| `{query}` | {int(size):,} | {a / 1e6:.3f} | {b / 1e6:.3f} "
                         f"| {percent(Fraction(b, a))} | {a / b:.2f}× |")
    return "\n".join(lines)


def render(studies):
    baseline = evidence.read(evidence.HERE / "baseline.json")
    evidence.packet.verify(baseline)
    data = []
    for name in studies:
        evidence.verify(name, baseline)
        parent = evidence.STUDIES[name][0]
        record = evidence.read(evidence.HERE / name / "runs.json")
        if name in HISTORICAL:
            evidence.check(parent == "ranked-key-sweep", "wrong historical reference")
        data.append((name, parent, record["totals"]))
    tables = []
    for clocks, header in ((PUBLIC, "Workflow"), (ENGINE, "Engine")):
        lines = [f"| {header} change | Parent | 489 | 1M | 5M | Equal weight |",
                 "| --- | --- | ---: | ---: | ---: | ---: |"]
        for name, parent, totals in data:
            lines.append(f"| [{name}]({name}/README.md) | {parent} | {columns(totals, clocks)} |")
        tables.append("\n".join(lines))
    return "\n\n".join(tables)


CURRENT = ("scale-intervals-and-ordering", "held-probe-pages", "mixed-group-intake", "ordered-dictionary-payload")
FOCUS = {
    "dictionary-consumption": ("string_distinct",),
    "scale-intervals-and-ordering": ("string_filter", "top_k", "inner_join", "string_distinct"),
    "held-probe-pages": ("inner_join", "left_join"),
    "mixed-group-intake": ("multikey_group", "string_distinct", "high_group"),
    "ordered-dictionary-payload": ("top_k",),
}


if __name__ == "__main__":
    for trial, probes in FOCUS.items():
        print(f"## {trial}\n\n{query_changes(trial, probes)}\n")
    print(render(HISTORICAL))
    print()
    print(render(CURRENT))
