# SPDX-License-Identifier: Apache-2.0
"""One unscored full-workflow CPU observation per admitted policy, engine and input."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys

TOP = Path.cwd()
HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(TOP / "scripts"), str(TOP / "benchmarks/traditional_analytics")]
if __name__ == "__main__":
    # Resolve the wheel before the source-only protocol helpers change sys.path.
    from query_surface.overall_workload import run
from query_surface.overall_workload import inputs, score
from query_surface.overall_workload.packet import ENGINES, read, key, digest
from native_workflow_protocol import strict_json


# The original two-policy receipts remain reproducible at their recorded revision.
PAIRED_DIAGNOSTIC = {
    "cpu_worker.py": "d6091621e9e77a742d4d6b1efa29a25bfcb5321b84f4cca93a4536af4515ef07",
    "cpu_study.py": "d27a46846ecf23bbd1dd73a270a1e8a311e334b40675d9b40cc52ce2682a0de6",
}


def policies(engine, scaling):
    if scaling and engine != "ShardLoom":
        raise ValueError("single-worker comparison requires ShardLoom")
    return {**({"one": 1} if scaling else {}), "four": 4, "auto": "omit parallelism overrides in child"}


def validate_grant(fields, mode, available, budget_mib):
    grant = {"one": 1, "four": 4, "auto": available}[mode]
    budget = budget_mib * 1024**2
    if (int(fields["execution_resource_admitted_max_parallelism"]) != grant
            or int(fields["execution_resource_admitted_memory_bytes"]) != budget
            or not 0 <= int(fields["execution_resource_observed_native_peak_reserved_bytes"]) <= budget
            or fields["execution_resource_parallelism_origin"] != ("automatic" if mode == "auto" else "context")
            or any(not 1 <= int(fields[name]) <= grant for name in
                   ("native_relational_source_workers", "native_relational_operator_workers"))):
        raise ValueError("worker or memory grant violated")


def validate_clocks(item, keys, total, mode):
    cpu = item["cpu"]
    for part in (*keys, total):
        span = cpu[part]
        if set(span) != {"wall_ns", "process_ns", "caller_ns"} or any(
                type(v) is not int or v < 0 for v in span.values()):
            raise ValueError("invalid clock reading")
        expected = (item["sql_to_arrow_ns"] - item["declaration_ns"] if part == "execution_to_arrow"
                    else item[part + "_ns"])
        if span["wall_ns"] != expected:
            raise ValueError("mismatched API clock")
    for name, n in cpu[total].items():
        if n != sum(cpu[k][name] for k in keys):
            raise ValueError("component sum mismatch")
    if item["mode"] != mode or min(cpu[total]["wall_ns"], cpu[total]["process_ns"]) <= 0:
        raise ValueError("incomplete CPU observation")


def verify(packet, answers, seal, rows, sessions, samples, mode, available):
    engine = seal["engine"]
    inputs.check_seal(packet, seal)
    replay = score.replay(packet, answers, dict(**seal, records=rows, sessions=sessions,
                                               samples=samples, guard_failures=[]))
    if len(sessions) != 6:
        raise ValueError("unexpected session split")
    for record in sessions:
        validate_clocks(record, ("import", "context", "registration"), "setup", mode)
    counts = {}
    for r in rows:
        c, v = r["case"], r["observation"]
        status = replay["rows"][key(c)]
        if c["case"] == "monthly_like":
            cast = "nearest-even" if engine == "DuckDB" else "truncating"
            if status != dict(status="semantics", detail=f"verified {cast} cast"):
                raise ValueError((engine, key(c), status))
        elif status["status"] != "pass":
            if not (engine == "DataFusion" and c["profile"] == "tpch" and c["case"] == "q01"
                    and status["status"] == "mismatch" and status["detail"].startswith("row 0 column 6:")):
                raise ValueError((engine, key(c), status))
        counts[status["status"]] = counts.get(status["status"], 0) + 1
        validate_clocks(v, ("declaration", "execution_to_arrow"), "sql_to_arrow", mode)
        if engine in ("ShardLoom", "Polars"):
            validate_clocks(v, ("declaration", "collect", "arrow_export"), "sql_to_arrow", mode)
        if engine == "ShardLoom":
            validate_grant(v["fields"], mode, available, c["budget_mib"])
    return counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("root", type=Path)
    parser.add_argument("engine", choices=ENGINES)
    parser.add_argument("label")
    parser.add_argument("revision")
    parser.add_argument("available", type=int)
    parser.add_argument("--library")
    parser.add_argument("--cli")
    parser.add_argument("--format", choices=inputs.KINDS)
    parser.add_argument("--manifest")
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--scaling", action="store_true", help="include a single-worker ShardLoom control")
    args = parser.parse_args()
    if not args.label.isalnum() or args.available <= 1 or args.engine not in ENGINES:
        raise ValueError("invalid label, hardware, or engine")
    modes = policies(args.engine, args.scaling)
    root = args.root.absolute()
    packet = read(args.archive)
    output = HERE / args.label
    run.WORKER = HERE / "cpu_worker.py"
    os.environ["SL_CPU_SOURCE"] = str(TOP)
    os.environ["SL_CPU_AVAILABLE"] = str(args.available)
    if output.resolve() != output or output.exists():
        raise ValueError("fresh unlinked output required")

    def state():
        seal = run.admission(root, packet, args.revision, args.library, args.cli, args.engine, args.format, args.manifest)
        inputs.check_seal(packet, seal)
        if args.engine != "ShardLoom":
            original = strict_json((root / "workers" / (args.engine.lower() + "-base") / "admission.json").read_bytes())
            if (original["build"]["packages"] != seal["build"]["packages"]
                    or original["comparison"]["packages"] != seal["comparison"]["packages"]):
                raise ValueError("package identity differs from local baseline")
        return dict(seal=seal, diagnostic={p.name: digest(p) for p in (run.WORKER, Path(__file__))},
                    automatic=args.available, policies=modes,
                    purpose="unscored CPU diagnostic only")

    with run.BenchmarkGuard(root, binary=Path(run.native.__file__), memory_gb=2) as guard:
        meta = state()
        answers = strict_json((root / "answers.json").read_bytes())
        guard.check()
        if args.check:
            print(args.engine, args.format or "Parquet", meta["diagnostic"])
            return
        output.mkdir()
        run.write_json(output / "admission.json", meta)
        for mode in modes:
            os.environ["SL_CPU_POLICY"] = mode
            folder = output / mode
            folder.mkdir()
            sessions, records = run.execute(root, folder, packet, answers, guard, args.engine, control=args.format)
            guard.check()
            counts = verify(packet, answers, meta["seal"], records, sessions, guard.samples, mode, args.available)
            run.write_json(folder / "verified.json", dict(sessions=sessions, counts=counts, verified=len(records)))
            print(args.engine, mode, counts, flush=True)
        guard.check()
        if meta != state():
            raise ValueError("diagnostic inputs or build changed")
        guard.check()
        files = {str(p.relative_to(output)): digest(p) for p in sorted(output.glob("**/*")) if p.is_file()}
        run.write_json(output / "finished.json", dict(observations=111 * len(modes), files=files,
                                                     samples=guard.samples, guard_failures=[]))


if __name__ == "__main__":
    main()
