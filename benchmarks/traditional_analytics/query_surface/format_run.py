# SPDX-License-Identifier: Apache-2.0
"""Single-pass format extension. No original or external comparison job is executed."""
from __future__ import annotations

import argparse
from collections import Counter
import gzip
from importlib import metadata
import json
import math
import os
from pathlib import Path
import platform
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[3]
SUITE = Path(__file__).resolve().parent
sys.path[:0] = [str(ROOT / "scripts"), str(ROOT / "python/src"), str(SUITE.parent)]

from local_uat_storage import MIB
from query_timing_report import query_phase_timings
from resources import BenchmarkGuard
from query_surface.datasets import file_hash
from query_surface.evidence import identity, worker_outcome
from query_surface.expanded_catalog import digest
from query_surface.expanded_freeze import read
from query_surface.expanded_run import raw_packet, verify_request_files
from query_surface.format_inputs import check_source
from query_surface.format_plan import (
    MEMORY_GB, TIMEOUT, add_format_argument, expectations, jobs, original_inputs, selected_formats, slots,
)
from query_surface.format_prepare import paths, runtime, validate_inputs
from query_surface.format_replay import replay
from query_surface.run import supervise, write_json
from query_surface.semantics import compare, result_from_record
from query_surface.specification import SURFACES

ENV = dict(POLARS_MAX_THREADS="2", RAYON_NUM_THREADS="2", OPENBLAS_NUM_THREADS="1",
           OMP_NUM_THREADS="1", MKL_NUM_THREADS="1", PYTHONDONTWRITEBYTECODE="1")


def program_state():
    def git(*args):
        return subprocess.check_output(["git", *args], cwd=ROOT, text=True).strip()

    if git("status", "--porcelain"):
        raise ValueError("require a clean, committed build")
    python = ROOT / "python/src/shardloom"
    if any(python.rglob("*.pyc")):
        raise ValueError("precompiled ShardLoom modules in source tree")
    programs = {ROOT / "Cargo.lock", ROOT / "Cargo.toml", SUITE.parent / "resources.py",
                Path(sys.executable).resolve(), *SUITE.glob("*.py"), *python.rglob("*.py")}
    programs.update(ROOT / "scripts" / name for name in (
        "query_timing_report.py", "local_uat_storage.py", "native_workflow_protocol.py",
        "timed_native_command.py", "run_clickbench_query_uat.py"))
    package = metadata.distribution("pyarrow")
    programs.update(Path(package.locate_file(f)).resolve() for f in package.files or ()
                    if str(f).endswith((".dylib", ".so", ".dist-info/RECORD")))
    return dict(revision=git("rev-parse", "HEAD"), tree=git("rev-parse", "HEAD^{tree}"),
                python=sys.version, platform=platform.platform(), pyarrow=package.version,
                executable=sys.executable, env={key: os.environ[key] for key in ENV},
                programs=[identity(p) for p in sorted(programs)])


def verify_controls(controls, engine, recipe, cases, *, only_format=None):
    wanted = {(kind, label, surface, case.identity)
              for kind in selected_formats(only_format) for label, case in cases.items()
              for surface in (SURFACES if label == "integer_expression_order"
                              else [recipe["queries"][label]["surface"]])}
    checked = controls["checks"]
    if (controls["runtime"] != engine or controls["status"] != "passed"
            or controls["scored"] is not False or len(checked) != len(wanted)
            or {tuple(row[:4]) for row in checked} != wanted
            or not all(len(row) == 5 and type(row[4]) is int and row[4] >= 0 for row in checked)):
        raise ValueError("incomplete independent query controls")


def admission(root, originals, *, only_format=None):
    formats = selected_formats(only_format)
    engine = runtime(root)
    recipe, cases, schedule = slots()
    sources = original_inputs(originals, recipe)
    expected, answers = expectations(originals, recipe, cases, schedule)
    prepared = read(root / "inputs.json")
    if (prepared["formats"] != list(formats)
            or prepared["original_seal"] != file_hash(root / "originals.json")
            or prepared["runtime"] != engine or prepared["expectations"] != expected
            or prepared["originals"] != list(sources.values())):
        raise ValueError("prepared input set or runtime differs")
    verify_controls(read(root / "controls.json"), engine, recipe, cases, only_format=only_format)
    inputs, workers = validate_inputs(root, recipe, sources, engine, prepared["readbacks"],
                                      prepared["writer_packages"], only_format=only_format)
    if prepared["inputs"] != inputs or prepared["workers"] != workers:
        raise ValueError("unbound source generation")
    frozen = {rec["path"]: rec for rec in (*inputs, *engine.values())}
    planned = list(jobs(root, recipe, schedule, answers, engine, only_format=only_format))
    requests = {stem: digest(job) for stem, _, job in planned}
    required = len(schedule) * len(formats)
    if (len(planned) != required or len(requests) != required
            or len(set(requests.values())) != required
            or [entry for _, entry, _ in planned] != [
                (kind, *slot) for kind in formats for slot in schedule]):
        raise ValueError(f"expected {required} unique requests in frozen format order")
    state = program_state()
    if state["pyarrow"] != prepared["writers"]["pyarrow"]:
        raise ValueError("different Arrow package")
    seal = dict(build=state, runtime=engine, jobs=requests, inputs=file_hash(root / "inputs.json"),
                formats=list(formats),
                controls=file_hash(root / "controls.json"), attempts_per_request=1,
                prior_results_reused=True, comparison_engine_invoked=False)
    return seal, planned, frozen, cases


def validate_outcome(job, kind, case, out):
    """Replay the same strict typed answer and validate the engine-owned clock."""
    if out["status"] != "passed":
        return
    if (job["engine"] != "native" or out["execution_engine"] != "native"
            or out["id"] != case.id or out["case_identity"] != case.identity):
        raise ValueError("incorrect execution identity")
    report = out["observation"]
    if (report["surface"] != job["surface"] or report["complete_consumption"] is not True
            or report["execution_mode"] != "first_query_fresh_session"
            or report["sql_declaration_submitted"] != (job["surface"] == "python_sql")):
        raise ValueError("incomplete public request or different interface")
    check_source(report["fields"], kind)
    compare(result_from_record(job["expected"]), result_from_record(out["actual"]), case.contract)
    clocks = report["clocks"]
    setup, engine, collect, delivery, workflow = (
        clocks[name + "_seconds"] for name in ("setup_and_declaration", "engine_execution",
                                               "collect_call", "delivery", "complete_workflow"))
    if not all(type(v) in (float, int) and 0 <= v and math.isfinite(v)
               for v in (setup, engine, collect, delivery, workflow)):
        raise ValueError("invalid native clock")
    native = query_phase_timings(report["fields"], workflow)
    if (any(clocks[k] != value for k, value in native.items()) or not 0 < engine <= collect
            or abs(workflow - setup - collect - delivery) >= 1e-8):
        raise ValueError("engine or workflow timing does not reconcile")


def capture(root, stem, entry, job, seal, guard):
    packets = root / "packets"
    active = root / "active" / stem
    active.mkdir(parents=True)
    job_path = active / "one.job.json"
    write_json(job_path, job)
    command = [sys.executable, "-B", str(SUITE / "expanded_worker.py"), "--job", str(job_path)]
    # The attempt marker precedes process creation. A failed process is a
    # permanent observation. Reopening a started cohort is prohibited.
    start = dict(entry=entry, seal=seal, request=digest(job))
    write_json(packets / (stem + ".start.json"), start)
    receipt = supervise(command, active / "one", TIMEOUT + 5, guard, job_sha256=file_hash(job_path))
    files = raw_packet(active)
    packet = dict(**start, receipt=receipt, files=files)
    data = json.dumps(packet, separators=(",", ":"), allow_nan=False).encode()
    output = packets / (stem + ".json.gz")
    with output.open("xb") as stream:
        stream.write(gzip.compress(data, compresslevel=4))
    if gzip.decompress(output.read_bytes()) != data:
        raise ValueError("archived packet differs")
    outcome = worker_outcome(receipt, (active / "one.stdout.json").read_bytes())
    for name, member in files.items():
        path = active / name
        if file_hash(path) != member["sha256"]:
            raise ValueError("active packet member changed")
        path.unlink()
    active.rmdir()
    return outcome, receipt, output.stat().st_size


def observe(root, originals, *, only_format=None):
    paths(root, originals)
    os.environ.update(ENV)
    if (root / "packets").exists() or (root / "seal.json").exists():
        raise ValueError("this generation already has an attempted or sealed pass")
    with BenchmarkGuard(root, binary=root / "runtime/shardloom", memory_gb=MEMORY_GB) as guard:
        seal, planned, frozen, cases = admission(root, originals, only_format=only_format)
        write_json(root / "seal.json", seal)
        sealed = file_hash(root / "seal.json")
        packets = root / "packets"
        packets.mkdir()
        statuses = Counter()
        payload = 0
        for stem, entry, job in planned:
            kind, _, _, label = entry
            if digest(job) != seal["jobs"][stem] or payload > 1536 * MIB:
                raise ValueError("request changed or evidence ceiling exceeded")
            verify_request_files(job, frozen)
            guard.check()
            outcome, receipt, size = capture(root, stem, entry, job, sealed, guard)
            payload += size
            verify_request_files(job, frozen)
            validate_outcome(job, kind, cases[label], outcome)
            if receipt.get("native_peak_rss_bytes", 0) > guard.rss_limit:
                raise RuntimeError("supervised worker exceeded the memory allowance")
            statuses[outcome["status"]] += 1
            print(sum(statuses.values()), stem, label, outcome["status"], flush=True)
            if outcome["status"] == "guard_failed":
                raise RuntimeError(receipt["guard_failures"])
        if (file_hash(root / "seal.json") != sealed
                or admission(root, originals, only_format=only_format)[0] != seal):
            raise ValueError("post-run generation, runtime or program check failed")
        packet_hashes = {p.name: file_hash(p) for p in sorted(packets.iterdir())}
        if len(packet_hashes) != 2 * len(planned):
            raise ValueError("packet count differs")
        guard.check()
        write_json(root / "finished.json", dict(
            seal=sealed, attempts=len(planned), status=dict(statuses), packet_hashes=packet_hashes,
            max_sampled_rss_bytes=max(s["owned_rss_bytes"] for s in guard.samples),
            rss_limit_bytes=guard.rss_limit, samples=len(guard.samples)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("check", "observe", "replay"))
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--originals", type=Path, required=True)
    add_format_argument(parser)
    args = parser.parse_args()
    if args.action != "observe":
        paths(args.root, args.originals)
        os.environ.update(ENV)
        with BenchmarkGuard(args.root, binary=args.root / "runtime/shardloom", memory_gb=MEMORY_GB):
            seal, planned, _, cases = admission(args.root, args.originals, only_format=args.only_format)
            if args.action == "check":
                print("Verified", len(planned), "frozen requests. No queries executed.")
            else:
                statuses = Counter(record[3]["status"] for record in replay(
                    args.root, seal, planned, cases, validate_outcome))
                print("Replayed", dict(statuses), "without executing any queries.")
    else:
        observe(args.root, args.originals, only_format=args.only_format)


if __name__ == "__main__":
    main()
