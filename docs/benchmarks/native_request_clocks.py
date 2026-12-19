# SPDX-License-Identifier: Apache-2.0
"""Report fresh-session requests from checked observations. No execution or timing."""

import csv
from decimal import Decimal
import gzip
import hashlib
import json
from pathlib import Path
import sys
from typing import NamedTuple


ROOT = Path(__file__).resolve().parent
SAVED = ROOT / "native-requests-source-reuse-2026-12-16" / "deferred-python-owners"
POLARS_LIFECYCLE = "6286197225c3c1252bc5b4e8bce79cc751b113f950a0ac00dbe259241a591bc0"
DECLARATIONS = "74a9656e2617bd6401a7171b0f16322806ec24c078a4403f7369629f9d5aad1d"
FIELDS = ("seq", "current_packet_sha256", "setup_s", "delivery_s", "workflow_s")
CLOCKS = (
    "Setup and declaration", "Engine execution", "Other work inside `collect()`",
    "Public `collect()`", "Result delivery", "Complete workflow",
)
COLUMNS = {
    "parquet": "ShardLoom Parquet",
    "polars-parquet": "Polars Parquet",
    "arrow-ipc": "ShardLoom IPC",
    "polars-arrow-ipc": "Polars IPC",
    "vortex": "ShardLoom prepared Vortex",
}
# Preserve both Polars partner sets in evidence checks. Only Parquet
# appears in the public comparison.
DISPLAY_COLUMNS = ("polars-parquet", "parquet", "arrow-ipc", "vortex")


def phases(row, recorded, *, polars=False):
    """The engine is inside collect. Never substitute a public clock for engine time."""
    key = "polars_" if polars else ""
    setup, delivery, workflow = (Decimal(recorded[key + k + "_s"]) for k in ("setup", "delivery", "workflow"))
    collect = Decimal(row["polars_collect_s" if polars else "current_collect_s"])
    if not all(v.is_finite() and v >= 0 for v in (setup, delivery, workflow, collect)) or collect == 0:
        raise ValueError("invalid public clock")
    if abs(workflow - setup - collect - delivery) >= Decimal("1e-8"):
        raise ValueError("public workflow does not reconcile")
    if polars:
        return setup, None, None, collect, delivery, workflow
    engine = Decimal(row["current_engine_s"])
    if not engine.is_finite() or not 0 < engine <= collect:
        raise ValueError("engine outside collection")
    return setup, engine, collect - engine, collect, delivery, workflow


def extract(row, blob, query):
    """Read a raw archived receipt only when its hash and frozen identity match."""
    if hashlib.sha256(blob).hexdigest() != row["current_packet_sha256"]:
        raise ValueError("request packet hash differs")
    packet = json.loads(gzip.decompress(blob))
    expected = [row["profile"], row["query"], row["format"], "native", row["surface"], row["role"]]
    if packet["seq"] != int(row["seq"]) or packet["entry"] != expected:
        raise ValueError("request slot differs")
    file = packet["files"]["one.stdout.json"]
    raw = file["utf8"].encode()
    if len(raw) != file["bytes"] or hashlib.sha256(raw).hexdigest() != file["sha256"]:
        raise ValueError("archived output differs")
    result = json.loads(raw, parse_float=Decimal)
    obs = result["observation"]
    clock = obs["clocks"]
    if (result["status"] != "passed" or result["execution_engine"] != "native"
            or result["case_identity"] != query["case_identity"] or result["id"] != query["id"]
            or len(result["actual"]["rows"]) != int(row["rows"])
            or obs["complete_consumption"] is not True or obs["surface"] != row["surface"]
            or obs["execution_mode"] != "first_query_fresh_session"
            or clock["engine_timing_reported"] is not True
            or clock["engine_execution_seconds"] != Decimal(row["current_engine_s"])
            or clock["collect_call_seconds"] != Decimal(row["current_collect_s"])):
        raise ValueError("completed request, declaration or recorded clocks differ")
    record = dict(zip(FIELDS, (row["seq"], row["current_packet_sha256"],
                               clock["setup_and_declaration_seconds"], clock["delivery_seconds"],
                               clock["complete_workflow_seconds"]), strict=True))
    phases(row, record)
    return record


def compare(rows, clocks, saved):
    """Partition by format and identity before forming common denominators."""
    columns = {name: {} for name in COLUMNS}
    controls = set()
    slots = set()
    partners = set()
    for row, record, partner in zip(rows, clocks, saved, strict=True):
        slot = row["seq"]
        if (row["current_status"] != "passed" or slot in slots or record["seq"] != slot or partner["seq"] != slot
                or row["current_packet_sha256"] != record["current_packet_sha256"]):
            raise ValueError("request clock alignment differs")
        slots.add(slot)
        values = phases(row, record)
        fmt = row["format"]
        role = row["role"]
        key = (row["profile"], row["query"], row["surface"], row["family"], row["rows"])
        if role == "interface":
            if fmt != "parquet" or row["profile"] != "small":
                raise ValueError("invalid interface control")
            controls.add((row["query"], row["surface"]))
        elif role == "matched" and fmt in ("parquet", "arrow-ipc"):
            partner_slot = row["polars_saved_seq"]
            if not partner_slot or partner_slot in partners:
                raise ValueError("nonunique saved Polars partner")
            partners.add(partner_slot)
            columns["polars-" + fmt][key] = phases(row, partner, polars=True)
        elif role != "prepared" or fmt != "vortex":
            raise ValueError("unexpected request population")
        if role != "matched" and (row["polars_saved_seq"] or row["polars_collect_s"] or any(
                partner[k] for k in ("polars_setup_s", "polars_delivery_s", "polars_workflow_s"))):
            raise ValueError("unmatched call has a comparator")
        if role != "interface":
            if key in columns[fmt]:
                raise ValueError("duplicate format workload")
            columns[fmt][key] = values
    common = columns["vortex"].keys()
    expected = {(q, s) for q in ("join", "top_k", "window")
                for s in ("cli_sql", "embedded_workflow", "python_sql", "typed_relation")}
    if (len(slots) != 489 or controls != expected or len(partners) != 318 or len(common) != 159
            or any(c.keys() != common for c in columns.values())):
        raise ValueError("incomplete or unequal format workloads")
    if sorted(int(slot) for slot in [*slots, *partners]) != list(range(807)):
        raise ValueError("frozen request slots differ")
    return {
        name: tuple(None if all(x is None for x in part) else sum(part)
                    for part in zip(*column.values(), strict=True))
        for name, column in columns.items()
    }


class Changes(NamedTuple):
    count: int
    delta: tuple[Decimal, ...]
    faster: tuple[int, ...]


def paired_changes(before, before_clocks, after, after_clocks):
    """Subtract each retained parent from its candidate on the same slots."""
    identity = "seq role format profile query surface family rows polars_saved_seq polars_collect_s".split()
    groups = {name: [] for name in ("all", "matched", "prepared", "interface", "dataframe")}
    seen = set()
    for prior, left, row, right in zip(before, before_clocks, after, after_clocks, strict=True):
        slot = prior["seq"]
        if slot in seen or any(prior[key] != row[key] for key in identity):
            raise ValueError("paired request differs")
        seen.add(slot)
        for observation, record in ((prior, left), (row, right)):
            if (observation["current_status"] != "passed" or record["seq"] != slot
                    or observation["current_packet_sha256"] != record["current_packet_sha256"]):
                raise ValueError("paired packet differs")
        if (left["current_packet_sha256"] == right["current_packet_sha256"]
                or any(Decimal(prior["current_" + field]) != Decimal(row["prior_" + field])
                       for field in ("engine_s", "collect_s"))):
            raise ValueError("retained parent differs")
        change = tuple(b - a for a, b in zip(phases(prior, left), phases(row, right), strict=True))
        groups["all"].append(change)
        if row["role"] not in ("matched", "prepared", "interface"):
            raise ValueError("unexpected paired role")
        groups[row["role"]].append(change)
        if row["role"] != "interface" and row["surface"] == "dataframe":
            groups["dataframe"].append(change)
    counts = {name: len(group) for name, group in groups.items()}
    if counts != dict(all=489, matched=318, prepared=159, interface=12, dataframe=459):
        raise ValueError("incomplete paired requests")
    return {
        name: Changes(len(group), tuple(map(sum, zip(*group, strict=True))),
                      tuple(sum(value < 0 for value in values) for values in zip(*group, strict=True)))
        for name, group in groups.items()
    }


def table(totals, precision=3, *, columns=None):
    """Render comparable 159-request columns, omitting the twelve interface controls."""
    if columns is None:
        columns = {name: COLUMNS[name] for name in DISPLAY_COLUMNS}
    header = " | ".join(columns.values())
    lines = [f"| Clock | {header} |", "| --- |" + " ---: |" * len(columns)]
    for i, label in enumerate(CLOCKS):
        cells = [label]
        for name in columns:
            if totals[name] is None:
                cells.append("Incomplete")
                continue
            value = totals[name][i]
            cells.append("Unavailable" if value is None else format(value, f".{precision}f"))
        if i in (3, 5):
            cells = [f"**{cell}**" for cell in cells]
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines)


def export(observations, packets):
    """Reconstruct a portable table on stdout from the original local archives."""
    raw = (ROOT / "native-requests-2026-12-13" / "requests.json").read_bytes()
    if hashlib.sha256(raw).hexdigest() != DECLARATIONS:
        raise ValueError("frozen declaration manifest differs")
    queries = json.loads(raw)["queries"]
    with observations.open(encoding="utf-8", newline="") as source:
        rows = list(csv.DictReader(source))
    records = [extract(row, (packets / f"{int(row['seq']):04d}.json.gz").read_bytes(),
                       queries[row["query"]]) for row in rows]
    raw = (SAVED / "lifecycle.csv").read_bytes()
    if hashlib.sha256(raw).hexdigest() != POLARS_LIFECYCLE:
        raise ValueError("saved lifecycle differs")
    compare(rows, records, csv.DictReader(raw.decode().splitlines()))
    writer = csv.DictWriter(sys.stdout, fieldnames=FIELDS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(records)


if __name__ == "__main__":
    if len(sys.argv) != 3:
        raise SystemExit("Usage: native_request_clocks.py OBSERVATIONS.csv PACKET_DIRECTORY")
    export(Path(sys.argv[1]), Path(sys.argv[2]))
