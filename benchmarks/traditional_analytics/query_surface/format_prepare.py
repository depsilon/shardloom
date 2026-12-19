# SPDX-License-Identifier: Apache-2.0
"""Prepare and seal additional file inputs without running any timed request."""
from __future__ import annotations

import argparse
from importlib import metadata
import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
SUITE = Path(__file__).resolve().parent
sys.path[:0] = [str(ROOT / "scripts"), str(ROOT / "python/src"), str(SUITE.parent)]

from local_uat_storage import require_local_path
from resources import BenchmarkGuard
from query_surface.datasets import DatasetSpec, SCHEMAS, file_hash
from query_surface.evidence import identity, no_fallback, worker_outcome
from query_surface.expanded_freeze import read
from query_surface.expanded_run import verify
from query_surface.format_inputs import check_source
from query_surface.format_plan import (
    MEMORY_GB, PROFILES, THREADS, add_format_argument, expectations, input_path, original_inputs,
    selected_formats, slots,
)
from query_surface.run import worker, write_json


def runtime(root):
    return {key: identity(root / "runtime" / name)
            for key, name in (("binary", "shardloom"), ("library", "_native.abi3.so"))}


def paths(root, originals):
    if not __debug__ or not sys.dont_write_bytecode:
        raise ValueError("run with -B and assertions enabled")
    for path in (root, originals, root / "tmp"):
        if require_local_path(path, Path.home(), sys.platform) != path or not path.is_dir():
            raise ValueError(f"require existing absolute local directory: {path}")
    if Path(os.environ["TMPDIR"]) != root / "tmp":
        raise ValueError("TMPDIR must be the isolated local tmp directory")
    if root.is_relative_to(originals) or originals.is_relative_to(root):
        raise ValueError("input generations must not overlap")


def writer_versions(packages: Path):
    if require_local_path(packages, Path.home(), sys.platform) != packages:
        raise ValueError("writer packages must be local")
    versions = {p.name: p.version for p in metadata.distributions(path=[str(packages)])}
    return {"pyarrow": metadata.version("pyarrow"),
            "fastavro": versions["fastavro"], "cramjam": versions["cramjam"]}


def input_job(root, source, engine, profile, table, kind):
    return dict(library=engine["library"]["path"], memory_bytes=MEMORY_GB << 30,
                parallelism=THREADS, comparison_input=kind, table=table,
                native_path=str(input_path(root, profile, table, kind)),
                source_paths=[source["path"]], original_sha256=source["sha256"])


def verify_worker(prefix, job, outcome):
    """Bind a successful full-file read or write to the supervised worker's actual output."""
    receipt_path = prefix.with_suffix(".receipt.json")
    receipt = read(receipt_path)
    submitted = prefix.with_suffix(".job.json")
    stdout = prefix.with_suffix(".stdout.json")
    stderr = prefix.with_suffix(".stderr.txt")
    if (receipt["command"] != [sys.executable, "-B", str(SUITE / "worker.py"), "--job", str(submitted)]
            or read(submitted) != job or file_hash(submitted) != receipt["job_sha256"]
            or str(stdout) != receipt["stdout"] or file_hash(stdout) != receipt["stdout_sha256"]
            or str(stderr) != receipt["stderr"] or file_hash(stderr) != receipt["stderr_sha256"]
            or worker_outcome(receipt, stdout.read_bytes()) != outcome):
        raise ValueError(f"preparation worker evidence differs: {prefix}")
    return identity(receipt_path)


def verify_readback(path, record, packages):
    """Use the same receipt binding when resuming preparation and admitting observations."""
    job = record["job"]
    name = path.name.removesuffix(".input.json")
    write = dict(status="passed", input=record["input"], write_report=record["write_report"],
                 comparison_engine_invoked=False)
    return [
        verify_worker(path.with_name(name + "-write"),
                      dict(job, kind="comparison_input", writer_packages=str(packages)), write),
        verify_worker(path.with_name(name + "-read"), dict(job, kind="readback"), record["proof"]),
    ]


def prepare_one(root, source, packages, engine, profile, table, kind, count, guard):
    job = input_job(root, source, engine, profile, table, kind)
    dst = Path(job["native_path"])
    dst.parent.mkdir(parents=True, exist_ok=True)
    prefix = root / "logs" / f"{profile}-{table}-{kind}"
    receipt = prefix.with_suffix(".input.json")
    if receipt.exists():
        # Resume only completed preparation, never a partially written source.
        saved = read(receipt)
        if saved["job"] != job or saved["input"] != identity(dst):
            raise ValueError(f"completed input changed: {dst}")
        verify_readback(receipt, saved, packages)
        return identity(receipt)
    guard.check()
    write, _ = worker(dict(job, kind="comparison_input", writer_packages=str(packages)),
                      prefix.with_name(prefix.name + "-write"), 600, guard)
    if write["status"] != "passed" or write["comparison_engine_invoked"] is not False:
        raise ValueError(f"input creation failed: {dst}: {str(write.get('detail'))[:500]}")
    if kind == "direct-vortex":
        no_fallback(write["write_report"])
    guard.check()
    proof, _ = worker(dict(job, kind="readback"), prefix.with_name(prefix.name + "-read"), 600, guard)
    if proof["status"] != "passed" or proof["comparison_engine_invoked"] is not False:
        raise ValueError(f"readback failed: {dst}: {str(proof.get('detail'))[:500]}")
    check_source(proof["native_report"], kind)
    if (proof["checked_rows"] != count or proof["source_rows"] != count
            or write["input"] != identity(dst)):
        raise ValueError(f"readback coverage or generation differs: {dst}")
    write_json(receipt, dict(job=job, input=write["input"], proof=proof, write_report=write["write_report"]))
    print(profile, table, kind, count, write["input"]["generation"]["bytes"], flush=True)
    return identity(receipt)


def validate_inputs(root, spec, sources, engine, receipts, packages, *, only_format=None):
    """Require exactly one original file and one full readback per table and format."""
    formats = selected_formats(only_format)
    required = len(PROFILES) * len(SCHEMAS) * len(formats)
    inputs, workers = [], []
    verify(receipts)
    expected = {record["path"] for record in receipts}
    for profile in PROFILES:
        counts = DatasetSpec(**spec["profiles"][profile]["spec"]).counts()
        for name in SCHEMAS:
            source = sources[profile, name]
            for kind in formats:
                path = root / "logs" / f"{profile}-{name}-{kind}.input.json"
                expected.remove(str(path))
                record = read(path)
                job, proof = record["job"], record["proof"]
                if (job != input_job(root, source, engine, profile, name, kind)
                        or record["input"]["path"] != job["native_path"]
                        or proof["status"] != "passed" or proof["comparison_engine_invoked"] is not False
                        or proof["checked_rows"] != counts[name] or proof["source_rows"] != counts[name]):
                    raise ValueError(f"input proof does not cover requested file: {path}")
                check_source(proof["native_report"], kind)
                if kind == "direct-vortex":
                    no_fallback(record["write_report"])
                workers.extend(verify_readback(path, record, packages))
                inputs.append(record["input"])
    if expected or len(receipts) != required or len({i["path"] for i in inputs}) != required:
        raise ValueError("incomplete or unexpected input receipt set")
    verify(inputs)
    return inputs, workers


def prepare(root, originals, packages, *, only_format=None):
    paths(root, originals)
    if (root / "packets").exists() or (root / "inputs.json").exists():
        raise ValueError("input generation is already sealed or attempted")
    engine = runtime(root)
    with BenchmarkGuard(root, binary=Path(engine["binary"]["path"]), memory_gb=MEMORY_GB) as guard:
        (root / "logs").mkdir(exist_ok=True)
        recipe, cases, schedule = slots()
        answers, _ = expectations(originals, recipe, cases, schedule)
        sources = original_inputs(originals, recipe)
        writers = writer_versions(packages)
        header = dict(originals=list(sources.values()), expectations=answers, writers=writers,
                      writer_packages=str(packages), runtime=engine,
                      formats=list(selected_formats(only_format)))
        source_file = root / "originals.json"
        if source_file.exists():
            if read(source_file) != header:
                raise ValueError("preparation inputs, writer versions or build changed")
        else:
            write_json(source_file, header)
        receipts = []
        for profile in PROFILES:
            counts = DatasetSpec(**recipe["profiles"][profile]["spec"]).counts()
            for kind in header["formats"]:
                for name in SCHEMAS:
                    receipts.append(prepare_one(root, sources[profile, name], packages, engine,
                                                profile, name, kind, counts[name], guard))
        inputs, workers = validate_inputs(root, recipe, sources, engine, receipts, packages,
                                          only_format=only_format)
        verify([*sources.values(), *answers, *engine.values()])
        guard.check()
        write_json(root / "inputs.json", dict(**header, inputs=inputs, readbacks=receipts, workers=workers,
                                             original_seal=file_hash(source_file)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--originals", type=Path, required=True)
    parser.add_argument("--writer-packages", type=Path, required=True)
    add_format_argument(parser)
    args = parser.parse_args()
    prepare(args.root, args.originals, args.writer_packages, only_format=args.only_format)


if __name__ == "__main__":
    main()
