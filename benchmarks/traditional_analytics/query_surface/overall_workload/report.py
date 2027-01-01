# SPDX-License-Identifier: Apache-2.0
"""Produce the same-host comparison from saved receipts, without execution."""

from __future__ import annotations

import argparse
from collections import Counter
import csv
import hashlib
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parents[3] / "scripts"), str(HERE.parents[1])]

from query_surface.overall_workload import impact
from query_surface.overall_workload.boundary import same_measurement
from query_surface.overall_workload.packet import ENGINES, IDENTITY, eligible, family, key, read, suite
from query_surface.overall_workload.recheck import load_run, verified_answers
from query_surface.overall_workload.score import CLOCKS, SETUP, PROTOCOL, decision, protocol_for
from query_surface.overall_workload.inputs import LABELS

HEAD = "| {} | ShardLoom | Polars | DuckDB | DataFusion |"
RULE = "| --- | ---: | ---: | ---: | ---: |"
ALL = (*CLOCKS, "engine_ns", "other_ns")
METRICS = (("Imports", "import_ns"), ("Context creation", "context_ns"),
           ("Parquet registration", "registration_ns"), ("Session setup", "setup_ns"),
           ("SQL declaration", "declaration_ns"), ("Engine execution", "engine_ns"),
           ("Other work inside `collect()`", "other_ns"), ("Public `collect()`", "collect_ns"),
           ("Arrow export", "arrow_export_ns"), ("Execution through Arrow", "execution_to_arrow_ns"),
           ("**SQL through Arrow**", "sql_to_arrow_ns"), ("**With session setup**", "complete_ns"))


def clocks(run, cohort):
    rows = [run["rows"][k] for k in cohort]
    if not rows or any(row["status"] != "pass" for row in rows):
        raise ValueError("missing verified result")
    profiles = {(k[1], k[2]) for k in cohort}
    sessions = [s for s in run["sessions"] if (s["profile"], s["budget_mib"]) in profiles]
    times = {k: sum(s[k] for s in sessions) for k in (*SETUP, "setup_ns")}
    for name in ALL:
        values = [row[name] for row in rows]
        if any(v is None for v in values) and not all(v is None for v in values):
            raise ValueError("partial timing column")
        times[name] = None if values[0] is None else sum(values)
    times["execution_to_arrow_ns"] = times["sql_to_arrow_ns"] - times["declaration_ns"]
    times["complete_ns"] = times["setup_ns"] + times["sql_to_arrow_ns"]
    return times


def line(name, values):
    return "| " + " | ".join([name, *("—" if v is None else f"{v / 1e9:.6f}" for v in values)]) + " |"


def comparison(packet, runs):
    if tuple(runs) != ENGINES or any(
            r["engine"] != e or not same_measurement(r["comparison"], runs["ShardLoom"]["comparison"])
            for e, r in runs.items()):
        raise ValueError("comparison requires identical local inputs, protocol, host and timing code")
    if any(list(r["rows"]) != [key(c) for c in packet["cases"]] for r in runs.values()):
        raise ValueError("different request population")
    common = [c for c in packet["cases"] if all(r["rows"][key(c)]["status"] == "pass" for r in runs.values())]
    if not common:
        raise ValueError("no matching answers")
    return common


def query_breakdown(common, run):
    """Partition the four-way cohort by statement, never by inferred operator time."""
    groups = {}
    for case in common:
        groups.setdefault(family(case), []).append(key(case))
    total = clocks(run, [key(c) for c in common])
    metrics = ("declaration_ns", "engine_ns", "other_ns", "arrow_export_ns", "sql_to_arrow_ns")

    def cells(label, count, timing):
        values = [timing[k] for k in metrics]
        if any(v is None for v in values) or sum(values[:-1]) != values[-1]:
            raise ValueError("incomplete ShardLoom query breakdown")
        share = timing["engine_ns"] / total["engine_ns"] if total["engine_ns"] else None
        fraction = "—" if share is None else f"{share:.2%}"
        return line(f"{label} | {count} | {fraction}", values)

    lines = ["", "## ShardLoom query time by family", "",
             "Each statement appears once. Engine time covers prepared query execution, including",
             "input reads, decoding, operators, output construction, validation and certification.",
             "A join in a TPC-H statement stays in TPC-H. The rows group whole queries.",
             "Share uses the common cohort’s total engine time. The four time components",
             "add to SQL through Arrow before rounding. Session setup is separate.", "",
             "| Query family | Cases | Engine share | SQL declaration, s | Engine, s | Other collect, s | Arrow, s | SQL through Arrow, s |",
             "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
    by_family = [(label, len(keys), clocks(run, keys)) for label, keys in groups.items()]
    for label, count, timing in sorted(by_family, key=lambda group: group[2]["engine_ns"], reverse=True):
        lines.append(cells(label, count, timing))
    lines.append(cells("**All common answers**", len(common), total))
    return lines


def table(packet, runs, *, observation=False):
    common = comparison(packet, runs)
    columns = [clocks(run, [key(c) for c in common]) for run in runs.values()]
    lines = [f"## Local Parquet timing on {len(common)} common answers", "",
             HEAD.format("Clock in seconds"), RULE]
    lines += [line(label, (t[name] for t in columns)) for label, name in METRICS]
    timing = ("SQL through Arrow includes declaration, collection and export." if observation else
              "The SQL-through-Arrow row governs trials. It includes declaration, collection and export.")
    lines += ["", timing,
              "The last row adds each represented session’s setup once. A dash means the API does",
              "not expose a comparable split. These are sums of measured calls. Warmups, retries",
              "and query construction outside the clock are absent."]
    lines.extend(impact.breakdown(common, runs))
    lines.extend(query_breakdown(common, runs["ShardLoom"]))
    lines += ["", "## Coverage on all 111 cases", "", HEAD.format("Status"), RULE]
    counters = [Counter(row["status"] for row in run["rows"].values()) for run in runs.values()]
    for name in ("pass", "semantics", "mismatch", "error", "timeout"):
        lines.append("| " + name + " | " + " | ".join(str(k[name]) for k in counters) + " |")
    for title, group in (("Workloads", suite), ("Query families", family), ("Original categories", lambda c: c["workload"])):
        lines += ["", f"## {title} on the same common answers", "", HEAD.format("SQL through Arrow in seconds"), RULE]
        groups = []
        for label in dict.fromkeys(map(group, common)):
            members = [key(c) for c in common if group(c) == label]
            values = [sum(r["rows"][k]["sql_to_arrow_ns"] for k in members) for r in runs.values()]
            groups.append((values[0], line(f"{label} ({len(members)})", values)))
        lines.extend(row for _, row in sorted(groups, reverse=True))
    lines += ["", "## Supplied Linux run", "", HEAD.format("Sum of SQL-through-Arrow medians in seconds"), RULE]
    for label in ("Standard", "Constrained", "TPC-H", "All"):
        selected = [c for c in packet["cases"] if (label == "All" or suite(c) == label)
                    and all(r["status"] == "pass" for r in packet["rows"][key(c)].values())]
        lines.append(line(f"{label} ({len(selected)})", (
            sum(round(packet["rows"][key(c)][e]["median_ms"] * 1e6) for c in selected) for e in ENGINES)))
    return "\n".join(lines) + "\n"


def details(packet, runs):
    comparison(packet, runs)
    for c in packet["cases"]:
        k = key(c)
        current = {e: runs[e]["rows"][k] for e in ENGINES}
        fastest, winner = impact.fastest(c, current)
        source = packet["rows"][k]
        original = [(source[e]["median_ms"], e) for e in eligible(c) if source[e]["status"] == "pass"]
        item = {**{field: c[field] for field in IDENTITY}, "family": family(c), "suite": suite(c),
                "sql_sha256": hashlib.sha256(c["sql"].encode()).hexdigest(),
                "common": all(v["status"] == "pass" for v in current.values())}
        measured = current["ShardLoom"].get("sql_to_arrow_ns")
        item["focus"] = impact.focus(c)
        item["local_gap_ns"] = measured - fastest if item["common"] else None
        item["local_fastest_eligible"] = winner if measured else None
        item["local_ratio"] = measured / fastest if fastest and measured else None
        supplied = source["ShardLoom"].get("median_ms")
        item["supplied_fastest_eligible"] = min(original)[1] if original and supplied else None
        item["supplied_ratio"] = supplied / min(original)[0] if original and supplied else None
        for e, row in current.items():
            item[e + "_status"] = row["status"]
            item[e + "_detail"] = row.get("detail", "").split("\n", 1)[0]
            for metric in ALL:
                item[e + "_" + metric] = row.get(metric)
            item[e + "_supplied_status"] = source[e]["status"]
            item[e + "_supplied_median_ms"] = source[e].get("median_ms")
        yield item


def verified_cast_clocks(run):
    """Require 110 standard answers and one completely verified local cast."""
    if len(run["rows"]) != 111:
        raise ValueError("expected all 111 results")
    special = [(k, r) for k, r in run["rows"].items() if r["status"] != "pass"]
    if (len(special) != 1 or special[0][0][-1] != "monthly_like"
            or special[0][1]["status"] != "semantics"
            or special[0][1].get("detail") != "verified truncating cast"):
        raise ValueError("expected one independently verified ShardLoom cast")
    cast = run["verified_cast"]
    if (any(type(cast[k]) is not int or cast[k] < 0 for k in (*CLOCKS, "engine_ns"))
            or cast["engine_ns"] > cast["collect_ns"] or cast["sql_to_arrow_ns"] <= 0
            or sum(cast[k] for k in CLOCKS[:3]) != cast["sql_to_arrow_ns"]):
        raise ValueError("invalid verified cast clocks")
    return cast


def full_decision(parent, candidate):
    """Use all 111 verified calls locally. The cast is absent from cross-engine ratios."""
    matching = decision(parent, candidate)
    if matching["decision"] == "invalid":
        return matching
    if matching["cases"] != 110 or matching["gained"]:
        raise ValueError("overall trials require a complete verified ShardLoom parent")
    totals = []
    for run, role in ((parent, "parent_ns"), (candidate, "candidate_ns")):
        cast = verified_cast_clocks(run)
        totals.append(matching[role] + cast["sql_to_arrow_ns"])
    old, new = totals
    return dict(decision="retain" if new < old else "drop", cases=111, parent_ns=old,
                candidate_ns=new, delta_ns=new - old, parent_cast=parent["verified_cast"],
                candidate_cast=candidate["verified_cast"])


def checked_native(run):
    """Include the single verified local cast only in ShardLoom-only totals."""
    rows = dict(run["rows"])
    for k, row in rows.items():
        if k[-1] == "monthly_like" and row == dict(status="semantics", detail="verified truncating cast"):
            cast = run["verified_cast"]
            rows[k] = dict(status="pass", **cast, other_ns=cast["collect_ns"] - cast["engine_ns"])
    return dict(run, rows=rows)


def clock_table(title, columns, cohort):
    header = "| " + " | ".join([title, *columns]) + " |"
    times = [clocks(run, cohort) for run in columns.values()]
    lines = [header, "| --- |" + " ---: |" * len(columns)]
    lines.extend(line(label.replace("Parquet registration", "Registration"), (col[name] for col in times))
                 for label, name in METRICS)
    return lines


def supplemental(packet, runs, controls, rows, *, observation=False):
    """Report each complete input independently. Never shrink the decision cohort."""
    parquet = runs["ShardLoom"]
    cases = packet["cases"]
    source = parquet["comparison"]
    local = {"Parquet": checked_native(parquet)}
    scope = ("This is an informational observation. File preparation is separate." if observation else
             "File preparation is separate. Only the full Parquet workflow determines retention.")
    lines = ["## ShardLoom by input on the same build", "", scope, ""]
    for name, run in controls.items():
        other = run["comparison"]
        if (run["engine"] != "ShardLoom" or other["protocol"] != protocol_for(name)
                or source["protocol"] != PROTOCOL or not same_measurement(source, dict(other, protocol=PROTOCOL))
                or any(run["build"][k] != parquet["build"][k]
                       for k in ("source", "tree", "library_sha256", "cli_sha256", "package"))
                or list(run["rows"]) != list(parquet["rows"])):
            raise ValueError(f"{LABELS[name]} requires the same host, ShardLoom build and statements")
        label = LABELS[name]
        local[label] = checked_native(run)
        prefix = {"vortex": "Vortex", "orc": "ORC", "ipc": "IPC"}[name]
        for item, c in zip(rows, cases, strict=True):
            row = run["rows"][key(c)]
            item[prefix + "_status"] = row["status"]
            item[prefix + "_detail"] = row.get("detail", "").split("\n", 1)[0]
            for metric in ALL:
                item[prefix + "_" + metric] = row.get(metric)

    population = [key(c) for c in cases]
    complete = {}
    for label, run in local.items():
        missing = [k for k in population if run["rows"][k]["status"] != "pass"]
        if not missing:
            complete[label] = run
            continue
        lines.append(f"**Incomplete {label}.** {len(missing)} of {len(cases)} "
                     "calls lack a verified answer. This input has no full timing.")
        lines += [f"- {k[1]} / {k[2]} MiB / {k[-1]} ({run['rows'][k]['status']})" for k in missing]
        lines.append("")
    if complete:
        lines += clock_table(f"Clock in seconds, {len(cases)} calls", complete, population)
        for metric, title in (("engine_ns", "Engine execution"), ("sql_to_arrow_ns", "SQL through Arrow")):
            lines += ["", f"### {title} by family, seconds", "",
                      "| Family | Cases | " + " | ".join(complete) + " |", "| --- | ---: |" + " ---: |" * len(complete)]
            for label in dict.fromkeys(map(family, cases)):
                keys = [key(c) for c in cases if family(c) == label]
                lines.append(line(f"{label} | {len(keys)}", (clocks(r, keys)[metric] for r in complete.values())))

    common = [key(c) for c in comparison(packet, runs)]
    cols = {"ShardLoom " + label: run for label, run in local.items()
            if all(run["rows"][k]["status"] == "pass" for k in common)}
    cols.update({e + " Parquet": runs[e] for e in ENGINES if e != "ShardLoom"})
    lines += ["", f"## Matched answers on local inputs and saved competitors ({len(common)})", ""]
    lines += clock_table("Clock in seconds", cols, common)
    return "\n".join(lines) + "\n\n"


def observation_totals(run):
    """Record complete verified native clocks without making a performance decision."""
    cast = verified_cast_clocks(run)
    totals = clocks(checked_native(run), list(run["rows"]))
    return dict(cases=len(run["rows"]), verified_cast=cast, engine_ns=totals["engine_ns"],
                sql_to_arrow_ns=totals["sql_to_arrow_ns"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("results", type=Path)
    parser.add_argument("root", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--shardloom", default="shardloom-base")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--parent", help="Apply the performance rule against this parent receipt")
    mode.add_argument("--observation", action="store_true",
                      help="Report verified native clocks without making a performance decision")
    for name, label in LABELS.items():
        parser.add_argument("--" + name, help=f"Supplemental same-wheel {label} receipt")
    args = parser.parse_args()
    packet = read(args.archive, args.results)
    answers = verified_answers(args.root)
    workers = args.root / "workers"
    runs = {e: load_run(workers / (args.shardloom if e == "ShardLoom" else e.lower() + "-base"),
                        packet, answers) for e in ENGINES}
    report = table(packet, runs, observation=args.observation)
    rows = list(details(packet, runs))
    metadata = {"comparison": runs["ShardLoom"]["comparison"],
                "engines": {e: {k: r[k] for k in ("build", "receipt_sha256", "sessions")} for e, r in runs.items()}}
    controls = {name: load_run(workers / getattr(args, name), packet, answers)
                for name in LABELS if getattr(args, name)}
    if args.observation:
        metadata["observation"] = observation_totals(runs["ShardLoom"])
        for run in controls.values():
            verified_cast_clocks(run)
    if controls:
        report = supplemental(packet, runs, controls, rows, observation=args.observation) + report
        for name, run in controls.items():
            metadata[name] = {k: run[k] for k in (
                "build", "receipt_sha256", "sessions", "comparison", "manifest_sha256")}
            if "verified_cast" in run:
                metadata[name]["verified_cast"] = run["verified_cast"]
    if args.parent:
        parent = load_run(workers / args.parent, packet, answers)
        metadata["decision"] = full_decision(parent, runs["ShardLoom"])
        metadata["comparable_110"] = decision(parent, runs["ShardLoom"])
        metadata["parent_sha256"] = parent["receipt_sha256"]
        print(json.dumps(metadata["decision"], allow_nan=False))
        outcome = metadata["decision"]
        if outcome["decision"] != "invalid":
            report += ("\n## ShardLoom decision on all 111 verified calls\n\n"
                       "SQL through Arrow includes the independently checked truncating cast. "
                       "The cross-engine table above excludes different answers.\n\n"
                       "| Clock in seconds | Parent | Candidate | Change |\n| --- | ---: | ---: | ---: |\n")
            before, after = outcome["parent_ns"], outcome["candidate_ns"]
            report += line("SQL through Arrow", (before, after, after - before)) + "\n"
            before += sum(s["setup_ns"] for s in parent["sessions"])
            after += sum(s["setup_ns"] for s in runs["ShardLoom"]["sessions"])
            report += line("Including session setup", (before, after, after - before)) + "\n"
            report += f"\n**{outcome['decision'].capitalize()}** on the SQL-through-Arrow total.\n"
    if args.observation:
        report = "# Informational timing observation\n\nNo performance decision was requested.\n\n" + report
    write_report(args.output, report, rows, metadata)


def write_report(output, report, rows, metadata):
    output.mkdir(parents=True, exist_ok=True)
    with (output / "timings.md").open("x", encoding="utf8") as stream:
        stream.write(report)
    with (output / "cases.csv").open("x", newline="", encoding="utf8") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    with (output / "environment.json").open("x", encoding="utf8") as stream:
        json.dump(metadata, stream, allow_nan=False, indent=2)
        stream.write("\n")


if __name__ == "__main__":
    main()
