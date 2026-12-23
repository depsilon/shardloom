# SPDX-License-Identifier: Apache-2.0
"""Reconstruct every checked observation and the same-host trial decision."""

from __future__ import annotations

from .answers import compare
from .inputs import KINDS, LABELS, control
from .packet import ARCHIVE, ANSWERS, ENGINES, key, suite

CLOCKS = ("declaration_ns", "collect_ns", "arrow_export_ns", "sql_to_arrow_ns")
SETUP = ("import_ns", "context_ns", "registration_ns")
PROTOCOL = dict(archive=ARCHIVE, answers=ANSWERS, format="Parquet", threads=4, warmups=0,
                samples=1, timeout_s=5, rpc_timeout_s=9, clock="SQL construction through Arrow return")


def protocol_for(name):
    return dict(PROTOCOL, format=LABELS[name]) if name is not None else PROTOCOL


def check_clocks(row, engine, budget_mib):
    total, declare = row["sql_to_arrow_ns"], row["declaration_ns"]
    if (engine not in ENGINES or not row["schema"] or type(total) is not int or total <= 0
            or type(declare) is not int or not 0 <= declare <= total):
        raise ValueError("invalid SQL-to-Arrow components")
    if engine in ("DuckDB", "DataFusion"):
        if row["collect_ns"] is not None or row["arrow_export_ns"] is not None:
            raise ValueError("no separate collect or export in this API")
    elif (any(type(row[k]) is not int or row[k] < 0 for k in CLOCKS[:3])
          or sum(row[k] for k in CLOCKS[:3]) != total):
        raise ValueError("invalid collect or Arrow components")
    if engine == "ShardLoom":
        from query_surface.arrow_comparison.report import validate_native

        validate_native(row)
        peak = row["fields"].get("execution_resource_observed_native_peak_reserved_bytes")
        if peak is not None and (not peak.isdecimal() or int(peak) > budget_mib * 1024**2):
            raise ValueError("reported peak exceeds the configured native memory budget")
    elif "fields" in row:
        raise ValueError("unexpected engine-only clock on a rival")


def summarize(case, answers, row, engine):
    if row["status"] != "returned":
        if (row["status"] not in ("timeout", "error") or not row.get("error")
                or any(k in row for k in (*CLOCKS, "answer"))):
            raise ValueError("invalid unsuccessful observation")
        return dict(status=row["status"], detail=row["error"])
    check_clocks(row, engine, case["budget_mib"])
    expected = answers[case["profile"]][case["case"]]
    difference = compare(expected, row["answer"], suite(case) == "TPC-H")
    if case["case"] == "monthly_like":
        if difference and not compare(answers["uniform"]["rounded_month"], row["answer"], False):
            return dict(status="semantics", detail="verified nearest-even cast")
        if not difference:
            return dict(status="semantics", detail="verified truncating cast")
    if difference:
        return dict(status="mismatch", detail=difference)
    native = other = None
    if engine == "ShardLoom":
        native = int(row["fields"]["native_query_execution_nanos"])
        other = row["collect_ns"] - native
    return dict(status="pass", **{k: row[k] for k in CLOCKS}, engine_ns=native, other_ns=other)


def setup_total(sessions, cases):
    expected = list(dict.fromkeys((c["profile"], c["budget_mib"]) for c in cases))
    seen = []
    for record in sessions:
        if (any(type(record[t]) is not int or record[t] < 0 for t in SETUP)
                or record["setup_ns"] != sum(record[t] for t in SETUP)):
            raise ValueError("invalid setup components")
        profile = (record["profile"], record["budget_mib"])
        if not seen or seen[-1] != profile:
            seen.append(profile)
    if expected != seen:
        raise ValueError("missing or reordered worker registration")
    return sum(record["setup_ns"] for record in sessions)


def total(rows, selected):
    return sum(rows[k]["sql_to_arrow_ns"] for k in selected)


def decision(parent, candidate):
    from .boundary import same_measurement

    if (parent["engine"] != "ShardLoom" or candidate["engine"] != "ShardLoom"
            or not same_measurement(parent["comparison"], candidate["comparison"])
            or parent["comparison"]["protocol"] != PROTOCOL
            or list(parent["rows"]) != list(candidate["rows"]) or len(parent["rows"]) != 111):
        raise ValueError("different protocol, host, harness, or case population")
    before, after = parent["rows"], candidate["rows"]
    required = {k for k, v in before.items() if v["status"] == "pass"}
    if not required:
        raise ValueError("no verified parent cohort")
    gained = {k for k, v in after.items() if v["status"] == "pass"} - required
    regressions = [k for k, v in after.items()
                   if (k in required and v["status"] != "pass") or v["status"] == "mismatch"
                   or (before[k]["status"] == "semantics" and v["status"] != "semantics")]
    if regressions:
        return dict(decision="invalid", regressions=regressions)
    old, new = total(before, required), total(after, required)
    return dict(decision="retain" if new < old else "drop", cases=len(required), gained=sorted(gained),
                parent_ns=old, candidate_ns=new, delta_ns=new - old)


def replay(packet, answers, run):
    cases = packet["cases"]
    name = control(run)
    protocol = protocol_for(name)
    if (run["engine"] not in ENGINES or (name and run["engine"] != "ShardLoom")
            or run["comparison"]["protocol"] != protocol or run["guard_failures"] or not run["samples"]
            or len(run["records"]) != len(cases) or len(cases) != 111):
        raise ValueError("invalid supervision or incomplete replay")
    setup_total(run["sessions"], cases)
    rows = {}
    for c, item in zip(cases, run["records"], strict=True):
        if item["case"] != c or key(c) in rows:
            raise ValueError("missing, duplicate or reordered query")
        row = item["observation"]
        if name and row["status"] == "returned":
            from query_surface.format_inputs import check_source
            check_source(row["fields"], KINDS[name])
        rows[key(c)] = summarize(c, answers, row, run["engine"])
    return dict(engine=run["engine"], comparison=run["comparison"], build=run["build"],
                sessions=run["sessions"], rows=rows)
