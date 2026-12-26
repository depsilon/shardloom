# SPDX-License-Identifier: Apache-2.0
"""Verify complete CPU receipts and export comparable request and setup clocks offline."""
from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parents[4] / "scripts"), str(HERE.parents[2])]
from cpu_study import PAIRED_DIAGNOSTIC, policies, verify
from native_workflow_protocol import strict_json
from query_surface.overall_workload import inputs
from query_surface.overall_workload.packet import ANSWERS, digest, family, read
from query_surface.overall_workload.score import summarize

SOURCES = (("ShardLoom", None), ("Polars", None), ("DuckDB", None), ("DataFusion", None),
           ("ShardLoom", "vortex"), ("ShardLoom", "orc"), ("ShardLoom", "ipc"))
REQUEST = ("declaration", "collect", "arrow_export", "execution_to_arrow", "sql_to_arrow")
SETUP = ("import", "context", "registration", "setup")
UNITS = ("wall_ns", "process_ns", "caller_ns")


def flatten(cpu, parts):
    return {part + "_" + unit: cpu.get(part, {}).get(unit) for part in parts for unit in UNITS}


def checked(folder, engine, scaling):
    modes = policies(engine, scaling)
    finish = strict_json((folder / "finished.json").read_bytes())
    expected = {"admission.json"} | {
        f"{mode}/{name}" for mode in modes
        for name in ("verified.json", "records.jsonl", *(f"session-{n}.log" for n in range(6)))
    }
    if (finish["observations"] != 111 * len(modes) or finish["guard_failures"] or not finish["samples"]
            or set(finish["files"]) != expected
            or any(digest(folder / f) != finish["files"][f] for f in expected)):
        raise ValueError("changed or incomplete CPU observation")
    meta = strict_json((folder / "admission.json").read_bytes())
    current = {n: digest(HERE / n) for n in ("cpu_worker.py", "cpu_study.py")}
    allowed = (current,) if scaling else (current, PAIRED_DIAGNOSTIC)
    if (meta["purpose"] != "unscored CPU diagnostic only" or meta["automatic"] <= 1 or meta["policies"] != modes
            or meta["diagnostic"] not in allowed):
        raise ValueError("wrong CPU diagnostic")
    return meta, finish


def observations(folders, packet, answers, scaling):
    sources = tuple(pair for pair in SOURCES if not scaling or pair[0] == "ShardLoom")
    if len(folders) != len(sources):
        raise ValueError("wrong number of CPU receipts")
    requests, setups, seals = [], [], []
    host = binaries = parquet = diagnostic = None
    for folder, (engine, source) in zip(folders, sources, strict=True):
        meta, finish = checked(folder, engine, scaling)
        seal = meta["seal"]
        if seal["engine"] != engine or inputs.control(seal) != source:
            raise ValueError("wrong engine or input")
        same_host = dict(seal["comparison"], automatic=meta["automatic"])
        protocol = same_host.pop("protocol")
        fmt = protocol["format"]
        if host is None:
            host, binaries, parquet = same_host, seal["build"], seal["inputs"]
            diagnostic = meta["diagnostic"]
        if (same_host != host or diagnostic != meta["diagnostic"] or (engine == "ShardLoom" and binaries != seal["build"])
                or (not source and seal["inputs"] != parquet)):
            raise ValueError("inconsistent hardware, build or inputs")
        seals.append(dict(engine=engine, format=fmt, build=seal["build"], manifest=seal.get("manifest_sha256"),
                          receipt_sha256=digest(folder / "finished.json")))
        for mode, policy in policies(engine, scaling).items():
            lanes = meta["automatic"] if mode == "auto" else policy
            base = dict(engine=engine, format=fmt, policy=mode, lanes=lanes)
            report = strict_json((folder / mode / "verified.json").read_bytes())
            records = [strict_json(x) for x in (folder / mode / "records.jsonl").read_bytes().splitlines()]
            sessions = report["sessions"]
            counts = verify(packet, answers, seal, records, sessions, finish["samples"], mode, meta["automatic"])
            if counts != report["counts"] or report["verified"] != len(records):
                raise ValueError("result counts changed")
            for session in sessions:
                setups.append(dict(**base, profile=session["profile"], budget_mib=session["budget_mib"],
                                   **flatten(session["cpu"], SETUP)))
            for item in records:
                c, o = item["case"], item["observation"]
                status = summarize(c, answers, o, engine)
                fields = o.get("fields", {})
                requests.append(dict(
                    **base, profile=c["profile"], budget_mib=c["budget_mib"], case=c["case"], family=family(c),
                    status=status["status"], detail=status.get("detail", ""),
                    admitted=fields.get("execution_resource_admitted_max_parallelism"),
                    source_workers=fields.get("native_relational_source_workers"),
                    operator_workers=fields.get("native_relational_operator_workers"),
                    reserved_peak_bytes=fields.get("execution_resource_observed_native_peak_reserved_bytes"),
                    engine_ns=fields.get("native_query_execution_nanos"), **flatten(o["cpu"], REQUEST)))
    return requests, setups, dict(host=host, receipts=seals, diagnostic=meta["diagnostic"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("answers", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("receipts", type=Path, nargs="+")
    parser.add_argument("--scaling", action="store_true")
    args = parser.parse_args()
    if digest(args.answers) != ANSWERS:
        raise ValueError("wrong answer reference")
    requests, setups, proof = observations(
        args.receipts, read(args.archive), strict_json(args.answers.read_bytes()), args.scaling
    )
    tables = {"requests": requests, "sessions": setups}
    if args.scaling:
        from query_surface.overall_workload.cpu.scaling import breakdown
        tables["families"] = list(breakdown(requests))
    args.output.mkdir()
    for name, rows in tables.items():
        with (args.output / (name + ".csv")).open("x", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(rows[0]), lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
    (args.output / "identity.json").write_text(json.dumps(proof, indent=2, allow_nan=False) + "\n")


if __name__ == "__main__":
    main()
