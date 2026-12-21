# SPDX-License-Identifier: Apache-2.0
"""A sealed comparison under the existing query-surface supervisor and storage guard."""

from __future__ import annotations

import argparse
import hashlib
from importlib import metadata
import os
import platform
import subprocess
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[3]
sys.path[:0] = [str(ROOT / "scripts"), str(HERE.parents[1])]

# Resolve the wheel before importing shared harness tools that add python/src.
import shardloom
from native_workflow_protocol import strict_json
from query_surface.arrow_comparison.fixture import (
    ENGINES, FROZEN, MEMORY_GB, ROWS, THREADS, contract, expectations, generate, verify_answers,
)
from query_surface.arrow_comparison.report import table, validate
from query_surface.datasets import file_hash
from query_surface.evidence import identity
from query_surface.run import BenchmarkGuard, supervise, write_json

ENV = {"POLARS_MAX_THREADS": str(THREADS), "RAYON_NUM_THREADS": str(THREADS),
       "OPENBLAS_NUM_THREADS": "1", "OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1"}
WORKER = HERE / "worker.py"


def freeze(root):
    """Create once. Never reuse a file based on its name or row count."""
    import shardloom._native as native

    with BenchmarkGuard(root, binary=Path(native.__file__), memory_gb=MEMORY_GB) as guard:
        for rows in ROWS:
            folder = root / str(rows)
            generate(folder, rows)
            guard.check()
            check_inputs(folder, rows)
            answers = expectations(folder)
            verify_answers(rows, answers)
            write_json(folder / "answers.json", answers)
            guard.check()
        write_json(root / "preparation.json", {"samples": guard.samples, "contract": FROZEN})


def check_inputs(folder, rows):
    files = {}
    for name, frozen in contract()["inputs"][str(rows)].items():
        path = folder / name
        if path != path.resolve() or not path.is_file():
            raise ValueError(f"invalid input: {name}")
        record = identity(path)
        if record["sha256"] != frozen["sha256"] or record["generation"]["bytes"] != frozen["bytes"]:
            raise ValueError(f"input differs from original Parquet bytes: {name}")
        files[name] = record
    return files


def inputs(root):
    cases = {}
    for rows in ROWS:
        folder = root / str(rows)
        answers = strict_json((folder / "answers.json").read_bytes())
        verify_answers(rows, answers)
        cases[str(rows)] = {"files": check_inputs(folder, rows), "answers": answers}
    return cases


def dist_hash(name):
    package = metadata.distribution(name)
    hashes = hashlib.sha256()
    if not package.files:
        raise ValueError(f"missing distribution inventory: {name}")
    for item in sorted(package.files, key=str):
        if str(item).endswith((".py", ".dylib", ".so", ".dist-info/RECORD")):
            path = Path(package.locate_file(item))
            hashes.update(str(item).encode() + b"\0" + bytes.fromhex(file_hash(path)))
    return {"version": package.version, "sha256": hashes.hexdigest()}


def state(root, engines, library_sha):
    import shardloom._native as native

    def git(*args):
        return subprocess.check_output(["git", *args], cwd=ROOT, text=True).strip()

    if git("status", "--porcelain"):
        raise ValueError("commit the harness and candidate before timing")
    if any(os.environ.get(key) != value for key, value in ENV.items()):
        raise ValueError("wrong comparison thread settings")
    library = Path(native.__file__).resolve()
    wheel_root = Path(sys.prefix).resolve()
    if (not library.is_relative_to(wheel_root) or not Path(shardloom.__file__).resolve().is_relative_to(wheel_root)
            or file_hash(library) != library_sha):
        raise ValueError("expected the exact installed ShardLoom wheel")
    distributions = {"shardloom": dist_hash("shardloom")}
    for name, version in contract()["versions"].items():
        if engines == ENGINES or name in ("numpy", "pyarrow"):
            distributions[name] = dist_hash(name)
            if distributions[name]["version"] != version:
                raise ValueError(f"wrong version of {name}")
    return {"system": platform.platform(), "architecture": platform.machine(), "python": sys.version,
            "cpu": (subprocess.check_output(["sysctl", "-n", "machdep.cpu.brand_string"], text=True).strip()
                    if sys.platform == "darwin" else platform.processor()),
            "affinity": sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None,
            "threads": THREADS, "memory_gb": MEMORY_GB, "env": ENV,
            "engines": list(engines), "contract": FROZEN, "cases": inputs(root),
            "program": git("rev-parse", "HEAD"), "tree": git("rev-parse", "HEAD^{tree}"),
            "library": identity(library), "executable": sys.executable,
            "worker": str(WORKER), "worker_sha256": file_hash(WORKER),
            "distributions": distributions}


def jobs(seal):
    for rows in ROWS:
        population = seal["cases"][str(rows)]
        # Balance first/last at the two sizes. Each engine sees the same SQL order.
        engines = seal["engines"]
        for engine in (engines if rows == ROWS[0] else reversed(engines)):
            entry = dict(engine=engine, rows=rows, answers=population["answers"],
                         path=str(Path(population["files"]["fact.parquet"]["path"]).parent),
                         version=seal["distributions"][engine.lower()]["version"])
            if engine == "ShardLoom":
                entry["library"] = seal["library"]["path"]
            yield f"{rows}-{engine}", entry


def replay(output):
    seal = strict_json((output / "admission.json").read_bytes())
    engines = tuple(seal["engines"])
    if engines not in (ENGINES, ENGINES[:1]) or seal["contract"] != FROZEN:
        raise ValueError("unrecognized comparison cohort")
    if (seal["env"] != ENV or seal["threads"] != THREADS or seal["memory_gb"] != MEMORY_GB
            or set(seal["cases"]) != set(map(str, ROWS))):
        raise ValueError("changed worker settings or populations")
    for name, version in contract()["versions"].items():
        if engines == ENGINES or name in ("numpy", "pyarrow"):
            if seal["distributions"][name]["version"] != version:
                raise ValueError(f"admitted distribution changed: {name}")
    for size, files in contract()["inputs"].items():
        admitted = seal["cases"][size]["files"]
        if set(admitted) != set(files) or any(
                admitted[key]["sha256"] != spec["sha256"]
                or admitted[key]["generation"]["bytes"] != spec["bytes"] for key, spec in files.items()):
            raise ValueError("admitted Parquet population changed")
    by_size = {rows: {} for rows in ROWS}
    for stem, job in jobs(seal):
        prefix = output / stem
        request = prefix.with_suffix(".job.json")
        receipt = strict_json(prefix.with_suffix(".receipt.json").read_bytes())
        command = [seal["executable"], "-IB", seal["worker"], str(request)]
        counters = strict_json(prefix.with_suffix(".timing.json").read_bytes())
        peak = counters["peak_rss_bytes"]
        if (counters["returncode"] != 0 or counters["seconds"] != receipt["seconds"]
                or type(peak) is not int or peak <= 0 or peak != receipt["native_peak_rss_bytes"]
                or int(prefix.with_suffix(".pid").read_text()) <= 0):
            raise ValueError(f"inconsistent resource evidence: {stem}")
        if (type(receipt["returncode"]) is not int or receipt["returncode"] != 0
                or receipt["guard_failures"] != [] or receipt["command"] != command
                or peak > (MEMORY_GB * 1024 + 512) * 1024**2
                or strict_json(request.read_bytes()) != job or file_hash(request) != receipt["job_sha256"]):
            raise ValueError(f"invalid or unsuccessful attempt: {stem}")
        for key, suffix in (("stdout", ".stdout.json"), ("stderr", ".stderr.txt")):
            path = prefix.with_suffix(suffix)
            if receipt[key] != str(path) or file_hash(path) != receipt[f"{key}_sha256"]:
                raise ValueError(f"changed worker output: {stem}")
        records = [strict_json(line) for line in prefix.with_suffix(".stdout.json").read_bytes().splitlines()]
        validate(records, job["engine"], job["rows"], job["answers"])
        by_size[job["rows"]][job["engine"]] = records
    return by_size, engines


def completed(output):
    finished = strict_json((output / "finished.json").read_bytes())
    if finished["hashes"] != {p.name: file_hash(p) for p in sorted(output.iterdir())
                              if p.name != "finished.json"}:
        raise ValueError("changed or incomplete output directory")
    return replay(output)


def with_rivals(current, saved):
    """Reuse only an approved four-engine pass made under the same comparison contract."""
    data, names = completed(current)
    reference, engines = completed(saved)
    if names != ENGINES[:1] or engines != ENGINES:
        raise ValueError("expected a native run and a complete four-engine control")
    seals = [strict_json((path / "admission.json").read_bytes()) for path in (current, saved)]
    for field in ("contract", "system", "cpu", "architecture", "affinity", "python", "env",
                  "worker_sha256", "threads", "memory_gb", "cases"):
        if seals[0][field] != seals[1][field]:
            raise ValueError(f"comparison conditions differ: {field}")
    for name in ("pyarrow", "numpy"):
        if seals[0]["distributions"][name] != seals[1]["distributions"][name]:
            raise ValueError(f"comparison distribution differs: {name}")
    return {n: {**reference[n], **data[n]} for n in ROWS}, engines


def observe(root, output, engines, library_sha):
    import shardloom._native as native

    with BenchmarkGuard(root, binary=Path(native.__file__), memory_gb=MEMORY_GB) as guard:
        output.mkdir()
        seal = state(root, engines, library_sha)
        write_json(output / "admission.json", seal)
        for stem, job in jobs(seal):
            guard.check()
            prefix = output / stem
            path = prefix.with_suffix(".job.json")
            write_json(path, job)
            receipt = supervise([sys.executable, "-IB", str(WORKER), str(path)], prefix, 180, guard,
                                job_sha256=file_hash(path))
            if receipt["returncode"] or receipt["guard_failures"]:
                raise ValueError(f"supervision failed, preserving all attempts: {stem}")
        if state(root, engines, library_sha) != seal:
            raise ValueError("inputs or runtime changed during execution")
        data, columns = replay(output)
        write_json(output / "finished.json", {
            "hashes": {p.name: file_hash(p) for p in sorted(output.iterdir())},
            "samples": guard.samples,
        })
        return data, columns


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("prepare", "compare", "native", "replay"))
    parser.add_argument("root", type=Path)
    parser.add_argument("--library-sha256")
    parser.add_argument("--name", default="comparison")
    parser.add_argument("--rivals", help="replay a native observation with this saved control")
    args = parser.parse_args()
    if not args.name or Path(args.name).name != args.name or args.name in (".", ".."):
        parser.error("provide a single new directory name")
    if args.rivals is not None and (args.action != "replay" or not args.rivals
                                    or Path(args.rivals).name != args.rivals or args.rivals in (".", "..")):
        parser.error("use --rivals with replay and a single saved directory name")
    root = args.root.absolute()
    if args.action == "prepare":
        freeze(root)
        return
    output = root / args.name
    if args.action == "replay":
        data, engines = with_rivals(output, root / args.rivals) if args.rivals else completed(output)
    else:
        if not args.library_sha256:
            parser.error("pass the previously verified installed extension digest")
        engines = ENGINES if args.action == "compare" else ENGINES[:1]
        data, engines = observe(root, output, engines, args.library_sha256)
    for rows in ROWS:
        print(f"## {rows:,} Parquet rows\n")
        print(table(data[rows], engines), end="\n\n")


if __name__ == "__main__":
    main()
