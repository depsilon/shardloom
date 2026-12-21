# SPDX-License-Identifier: Apache-2.0
"""Check complete ordered answers before comparing public SQL-to-Arrow clocks."""

from __future__ import annotations

from statistics import geometric_mean

from query_timing_report import query_phase_timings
from query_surface.evidence import no_fallback
from .fixture import ENGINES, contract, verify_answers


def validate_native(row):
    no_fallback(row["fields"])
    query_phase_timings(row["fields"], row["collect_ns"] / 1e9)
    if int(row["fields"]["native_query_execution_nanos"]) > row["collect_ns"]:
        raise ValueError("native execution exceeds collection")


def validate(records, engine, rows, answers):
    expected = verify_answers(rows, answers)
    if engine not in ENGINES or [r["query"] for r in records] != list(contract()["sql"]):
        raise ValueError("incomplete, duplicate or reordered SQL cases")
    for row in records:
        if ((row["engine"], row["rows"], row["status"]) != (engine, rows, "passed")
                or row["answer"] != expected[row["query"]] or not row["schema"]):
            raise ValueError(f"failed or mismatched result: {row['query']}")
        total, declare = row["sql_to_arrow_ns"], row["declaration_ns"]
        if type(total) is not int or type(declare) is not int or not 0 <= declare < total:
            raise ValueError("invalid outer clocks")
        collect, export = row["collect_ns"], row["arrow_export_ns"]
        if engine in ("ShardLoom", "Polars"):
            if (type(collect) is not int or type(export) is not int or min(collect, export) < 0
                    or declare + collect + export != total):
                raise ValueError("unreconciled collection and Arrow clocks")
        elif collect is not None or export is not None:
            raise ValueError("this adapter only returns a combined execution and export")
        if engine == "ShardLoom":
            validate_native(row)
        elif "fields" in row:
            raise ValueError("unexpected native clock on a rival")


def totals(rows):
    def summed(field):
        values = [r[field] for r in rows]
        return sum(values) if all(t is not None for t in values) else None

    engine = (sum(int(r["fields"]["native_query_execution_nanos"]) for r in rows)
              if all("fields" in r for r in rows) else None)
    collected = summed("collect_ns")
    return {
        "SQL declaration": summed("declaration_ns"),
        "Engine execution": engine,
        "Other work inside `collect()`": None if engine is None else collected - engine,
        "Public `collect()`": collected,
        "Arrow export": summed("arrow_export_ns"),
        "Execution through Arrow": summed("sql_to_arrow_ns") - summed("declaration_ns"),
        "SQL through Arrow": summed("sql_to_arrow_ns"),
    }


def table(records, names):
    """Columns are per-engine observations on the same 13 SQL requests, in ms."""
    columns = [totals(records[key]) for key in names]

    def line(title, values):
        cells = ["Unavailable" if value is None else f"{value / 1e6:.3f}" for value in values]
        return "| " + " | ".join([title, *cells]) + " |"

    def heading(title):
        return ["| " + " | ".join([title, *names]) + " |", "| --- |" + " ---: |" * len(names)]

    lines = heading("Clock, ms")
    lines.extend(line(metric, (col[metric] for col in columns)) for metric in columns[0])
    lines.extend(["", *heading("Query, ms")])
    cases = tuple(contract()["sql"])
    for engine in names:
        if tuple(r["query"] for r in records[engine]) != cases:
            raise ValueError("cannot compare different case sets")
    ratios = []
    for i, name in enumerate(cases):
        times = [records[key][i]["sql_to_arrow_ns"] for key in names]
        lines.append(line(name, times))
        if tuple(names) == ENGINES:
            ratios.append(times[0] / min(times[1:]))
    if ratios:
        lines.extend(["", f"Geometric mean versus fastest rival per query = {geometric_mean(ratios):.4f}×."])
    return "\n".join(lines)
