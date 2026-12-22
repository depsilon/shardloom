# SPDX-License-Identifier: Apache-2.0
"""Check 5M fact-file demand from saved observations and physical inventories only."""

import argparse
from decimal import Decimal
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import handoff
from handoff import evidence as ev

TRIAL = "mixed-group-intake"
ROOT = ev.HERE / TRIAL
FORMATS = ("vortex", "direct-vortex")
QUERIES = ("selective_filter", "broad_filter", "string_filter", "scan_sum", "nullable_aggregate",
           "low_cardinality_group", "high_cardinality_group", "multikey_group", "join",
           "top_k", "distinct", "window")


def cases():
    ev.check(ev.sha(ROOT / "runs.json") == "b825bd90ad306535236cef279cf394c6c499b2923e9de6de2c40e86f4785579a", "different retained run")
    ev.verify(TRIAL, ev.read(ev.HERE / "baseline.json"))
    rows = ev.rows(ROOT / "observations.csv") + ev.rows(ROOT / "formats.csv")
    wanted = {(q, f) for q in QUERIES for f in ("parquet", *FORMATS)}
    selected = [r for r in rows if r["profile"] == "scale" and r["format"] in ("parquet", *FORMATS)]
    index = {(r["query"], r["format"]): r for r in selected}
    ev.check(wanted == index.keys() and len(selected) == len(index), "incomplete or duplicate scale profile")
    return index


def identity(fmt):
    if fmt == "vortex":
        rows = ev.rows(ev.HERE.parent / "evidence/native-request-costs-2026-12-17/ingest.csv")
        keys = {(int(r["artifact"]), r["vortex_sha256"]) for r in rows if r["build"] == "330"
                and r["profile"] == "scale" and r["table"] == "fact" and r["rows"] == "5000000"}
    else:
        keys = {(int(r["bytes"]), r["sha256"]) for r in ev.rows(ROOT / "sources.csv")
                if r["format"] == fmt and r["profile"] == "scale" and r["table"] == "fact"
                and r["rows"] == "5000000"}
    (size, digest), = keys
    return [size, digest]


def layout(data):
    ev.check(data["schema_version"] == "shardloom_physical_encoding_inventory_v1"
             and data["provider_version"] == "=0.93.0" and data["complete_flat_inspection"] is True
             and data["all_referenced_segments_are_flat"] is True and data["summary_only"] is True
             and data["external_engine_invoked"] is False and data["fallback_attempted"] is False
             and data["flat_reference_count"] == data["unique_flat_segments"], "ambiguous segment ownership")
    fields = {}
    for c in data["columns"]:
        name, = c["column_path"]
        kind = tuple(c["auxiliary_path"])
        ev.check(kind in ((), ("values",), ("zones",)), "unknown auxiliary layout")
        column = fields.setdefault(name, {})
        key = kind[0] if kind else "data"
        ev.check(key not in column and c["unique_referenced_segments"] == c["flat_references"],
                 "duplicate field or shared segment")
        column[key] = [c["flat_references"], c["referenced_segment_bytes_non_additive"]]
    return dict(file=[data["artifact"]["bytes"], data["artifact"]["sha256"].removeprefix("sha256:")],
                flat=[data["unique_flat_segments"], data["unique_flat_segment_bytes"]], fields=fields)


def scan(root, row):
    fields, _ = handoff.verified_fields(root, row)
    report = ev.packet.strict_json(fields["local_primitive_native_io_file_scans_json"].encode())
    fact, = [c for c in report["contracts"] if c["source_rows"] == 5_000_000]
    source, = [s for s in report["sources"] if s["source"] == fact["source"]]
    ev.check(fact["invocations"] == 1 and not fact["residual_predicate_columns"]
             and Decimal(fields["native_query_execution_nanos"]) == Decimal(row["current_engine_s"]) * 10**9,
             "different scan or clock")
    return dict(packet=handoff.identity(row)[-1], available=fact["available_columns"],
                projected=fact["projected_columns"], pushed=fact["pushed_predicate_columns"],
                scans=fact["provider_scan_invocations"], delivered=fact["delivered_rows"],
                segments=source["segment_requests"], reads=source["completed_read_requests"],
                completed=source["completed_read_bytes"])


def extract(root, prepared, direct):
    index = cases()
    saved = {}
    for fmt, inventory in zip(FORMATS, (prepared, direct), strict=True):
        item = layout(ev.read(inventory))
        item["requests"] = {q: scan(root, index[q, fmt]) for q in QUERIES}
        saved[fmt] = item
    return saved


def totals(parts):
    return [sum(col) for col in zip(*parts, strict=True)]


def projected(fields, req):
    names = set(req["projected"]) | set(req["pushed"])
    ev.check(req["available"] == len(fields) and names and names <= fields.keys()
             and len(names) == len(req["projected"]) + len(req["pushed"]), "wrong field set")
    if not req["scans"]:
        ev.check(not any(req[k] for k in ("delivered", "segments", "reads", "completed")), "metadata read")
        return 0, 0
    count, size = totals(pair for name in names for kind, pair in fields[name].items()
                         if kind != "zones" or name in req["pushed"])
    ev.check(req["scans"] == 1 and count == req["segments"] and req["completed"] >= size
             and 0 < req["reads"] <= count, "layout does not reconcile with source")
    return len(names), size


def render(saved):
    index = cases()
    ev.check(set(saved) == set(FORMATS), "wrong formats")
    lines = ["| 5M request | Parquet ms | Prepared ms | Direct ms |",
             "| --- | ---: | ---: | ---: |"]
    for q in QUERIES:
        clocks = [Decimal(index[q, f]["current_engine_s"]) * 1000 for f in ("parquet", *FORMATS)]
        lines.append(f"| `{q}` | " + " | ".join(f"{t:.3f}" for t in clocks) + " |")
    lines.extend(["", "| Fact file | Query | Fields read | Segments | Reads | Layout bytes | Completed bytes | Difference |",
                  "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |"])
    for fmt in FORMATS:
        item = saved[fmt]
        fields = item["fields"]
        ev.check(item["file"] == identity(fmt) and set(item["requests"]) == set(QUERIES)
                 and all("data" in col and col.keys() <= {"data", "values", "zones"} for col in fields.values()),
                 "different file or inventory")
        parts = [v for c in fields.values() for v in c.values()]
        ev.check(all(len(v) == 2 and all(type(n) is int and n > 0 for n in v) for v in parts)
                 and totals(parts) == item["flat"] and item["flat"][1] < item["file"][0], "bad segment totals")
        label = "Prepared" if fmt == "vortex" else "Direct"
        for q in QUERIES:
            r = item["requests"][q]
            ev.check(all(type(r[k]) is int and r[k] >= 0 for k in
                         ("available", "segments", "completed", "reads", "delivered", "scans"))
                     and r["packet"] == handoff.identity(index[q, fmt])[-1]
                     and r["scans"] == int(q not in ("scan_sum", "nullable_aggregate")),
                     "wrong scan or packet")
            n, size = projected(fields, r)
            lines.append(f"| {label} | `{q}` | {n} | {r['segments']:,} | {r['reads']:,} | "
                         f"{size:,} | {r['completed']:,} | {r['completed'] - size:,} |")
    return "\n".join(lines)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--extract", type=Path, nargs=3, metavar=("RUN", "PREPARED_INVENTORY", "DIRECT_INVENTORY"))
    args = parser.parse_args()
    if args.extract:
        result = extract(*args.extract)
        render(result)
        print(json.dumps(result, sort_keys=True, indent=2))
    else:
        print(render(ev.read(HERE / "vortex-demand.json")))
