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


if __name__ == "__main__":
    print(render(HISTORICAL))
