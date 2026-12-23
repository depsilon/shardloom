# SPDX-License-Identifier: Apache-2.0
"""Compare two saved ShardLoom receipts for one supplemental input, without execution."""

from __future__ import annotations

import argparse
import hashlib
from pathlib import Path
import sys

sys.path[:0] = [str(Path(__file__).resolve().parents[4] / "scripts"),
                str(Path(__file__).resolve().parents[2])]

from query_surface.overall_workload import report
from query_surface.overall_workload.boundary import same_measurement
from query_surface.overall_workload.inputs import LABELS
from query_surface.overall_workload.packet import IDENTITY, family, key, read, suite
from query_surface.overall_workload.recheck import load_run, verified_answers
from query_surface.overall_workload.score import protocol_for


def compare(packet, name, parent, candidate):
    keys = [key(c) for c in packet["cases"]]
    if (name not in LABELS or not parent.get("manifest_sha256")
            or parent["manifest_sha256"] != candidate.get("manifest_sha256")
            or not same_measurement(parent["comparison"], candidate["comparison"])):
        raise ValueError("different source generation, host or measurement")
    runs = {}
    evidence = {"input": name}
    for label, run in (("Parent", parent), ("Candidate", candidate)):
        if (run["engine"] != "ShardLoom" or run["comparison"]["protocol"] != protocol_for(name)
                or list(run["rows"]) != keys):
            raise ValueError("unexpected engine, input or case population")
        report.verified_cast_clocks(run)
        runs[label] = report.checked_native(run)
        evidence[label] = {k: run[k] for k in (
            "build", "receipt_sha256", "sessions", "comparison", "manifest_sha256", "verified_cast")}
        evidence[label]["clocks"] = report.clocks(runs[label], keys)
    rows = []
    for c in packet["cases"]:
        k = key(c)
        row = {**dict(zip(IDENTITY, k, strict=True)), "family": family(c), "suite": suite(c),
               "sql_sha256": hashlib.sha256(c["sql"].encode()).hexdigest()}
        for label, run in runs.items():
            row[label + "_status"] = "verified truncating cast" if c["case"] == "monthly_like" else "pass"
            for metric in report.ALL:
                row[label + "_" + metric] = run["rows"][k][metric]
        rows.append(row)
    lines = [f"# {LABELS[name]} on the same 111 requests", "",
             "One pass per build on the same input generation. Both include the independently",
             "verified monthly cast. The retained Parquet decision and rival results are unchanged.", ""]
    lines += report.clock_table("Seconds", runs, keys)
    lines += ["", "## Whole queries by family, seconds", "",
              "| Family | Queries | Parent engine | Candidate engine | Parent SQL through Arrow | Candidate SQL through Arrow |",
              "| --- | ---: | ---: | ---: | ---: | ---: |"]
    for category in sorted({row["family"] for row in rows}):
        subset = [row for row in rows if row["family"] == category]
        lines.append(report.line(f"{category} | {len(subset)}", (
            sum(row[label + "_" + metric] for row in subset)
            for metric in ("engine_ns", "sql_to_arrow_ns") for label in runs)))
    return "\n".join(lines) + "\n", rows, evidence


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("archive", "results", "root", "output"):
        parser.add_argument(arg, type=Path)
    parser.add_argument("input", choices=LABELS)
    parser.add_argument("parent")
    parser.add_argument("candidate")
    args = parser.parse_args()
    packet = read(args.archive, args.results)
    answers = verified_answers(args.root)
    runs = [load_run(args.root / "workers" / name, packet, answers)
            for name in (args.parent, args.candidate)]
    report.write_report(args.output, *compare(packet, args.input, *runs))


if __name__ == "__main__":
    main()
