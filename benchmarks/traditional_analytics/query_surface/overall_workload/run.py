# SPDX-License-Identifier: Apache-2.0
"""One supervised pass over the frozen workload, with supplemental ShardLoom inputs."""

from __future__ import annotations

import argparse
from importlib.util import find_spec
import json
import os
from pathlib import Path
import platform
import re
import select
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[3]
sys.path[:0] = [str(ROOT / "scripts"), str(HERE.parents[1])]

# Resolve the installed wheel before any helpers add the source checkout.
import shardloom
import shardloom._native as native
from native_workflow_protocol import strict_json
from query_surface.arrow_comparison.run import dist_hash
from query_surface.evidence import identity
from query_surface.overall_workload.packet import ANSWERS, ENGINES, digest, read
from query_surface.overall_workload.prepare import verify
from query_surface.overall_workload.score import PROTOCOL, protocol_for, replay, summarize
from query_surface.overall_workload import inputs
from query_surface.run import BenchmarkGuard, write_json
from run_clickbench_query_uat import stop_process

THREADS = {"OPENBLAS_NUM_THREADS": "1", "OMP_NUM_THREADS": "1", "RAYON_NUM_THREADS": "4",
           "MKL_NUM_THREADS": "1", "POLARS_MAX_THREADS": "4"}
WORKER = HERE / "worker.py"


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT, text=True).strip()


def admission(root, packet, revision, library_sha, cli_sha, engine, control=None, manifest_sha=None):
    if (control is None) != (manifest_sha is None) or (control and engine != "ShardLoom"):
        raise ValueError("supplemental runs require ShardLoom and a verified input manifest")
    if git("status", "--porcelain") or not re.fullmatch("[0-9a-f]{40}", revision):
        raise ValueError("commit the harness and identify the source revision before timing")
    if any(os.environ.get(k) != v for k, v in THREADS.items()):
        raise ValueError("wrong thread settings")
    if engine == "ShardLoom":
        changed = git("diff", "--name-only", revision, "HEAD", "--", "*.rs", "**/Cargo.toml", "Cargo.toml",
                      "Cargo.lock", "python/src", "python/pyproject.toml", "rust-toolchain.toml", ".cargo")
        if changed:
            raise ValueError(f"wheel revision differs from current sources: {changed}")
        lib = Path(native.__file__).resolve()
        source = Path(shardloom.__file__).resolve()
        cli, = source.parent.glob("bin/*/shardloom")
        if (not all(p.is_relative_to(Path(sys.prefix).resolve()) for p in (lib, cli.resolve(), source))
                or digest(lib) != library_sha or digest(cli) != cli_sha):
            raise ValueError("verify both wheel binaries against the build receipt")
        build = dict(source=revision, tree=git("rev-parse", revision + "^{tree}"),
                     library_sha256=library_sha, cli_sha256=cli_sha, package=dist_hash("shardloom"))
    else:
        versions = {"Polars": {"polars": "2.2.0", "polars-runtime-32": "2.2.0"},
                    "DuckDB": {"duckdb": "2.0.1"}, "DataFusion": {"datafusion": "55.0.0"}}[engine]
        packages = {name: dist_hash(name) for name in versions}
        if {name: info["version"] for name, info in packages.items()} != versions:
            raise ValueError("wrong competitor version")
        build = dict(packages=packages)
    build["harness"] = git("rev-parse", "HEAD")
    boundary = ("worker.py", "run.py", "packet.py", "score.py", "answers.py", "inputs.py")
    programs = {str((HERE / name).relative_to(ROOT)): digest(HERE / name) for name in boundary}
    for path in (HERE.parents[1] / "resources.py", HERE.parent / "evidence.py", HERE.parent / "format_inputs.py",
                 ROOT / "scripts" / "query_timing_report.py"):
        programs[str(path.relative_to(ROOT))] = digest(path)
    for file in ("worker.py", "report.py", "fixture.py", "run.py"):
        path = HERE.parent / "arrow_comparison" / file
        programs[str(path.relative_to(ROOT))] = digest(path)
    files = {}
    for name, record in packet["inputs"].items():
        path = root / "inputs" / name
        verify(path, record)
        files[name] = identity(path)
    supplemental = {}
    if control:
        manifest, files = inputs.admit(root, packet, control, manifest_sha)
        supplemental = {control: manifest, "manifest_sha256": manifest_sha}
    if digest(root / "answers.json") != ANSWERS:
        raise ValueError("answers changed")
    packages = {name: dist_hash(name) for name in ("numpy", "pyarrow")}
    if (packages["numpy"]["version"], packages["pyarrow"]["version"]) != ("2.5.5", "26.0.1"):
        raise ValueError("wrong fixture reader versions")
    cpu = (subprocess.check_output(["sysctl", "-n", "machdep.cpu.brand_string"], text=True).strip()
           if sys.platform == "darwin" else platform.processor())
    protocol = protocol_for(control)
    if control in {"ipc", "orc"} and manifest["writer_package"] != packages["pyarrow"]:
        raise ValueError("input writer differs from verified PyArrow package")
    comparison = dict(protocol=protocol, python=sys.version, platform=platform.platform(), cpu=cpu,
                      affinity=sorted(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None,
                      machine=platform.machine(), threads=THREADS, packages=packages, programs=programs)
    return dict(engine=engine, comparison=comparison, build=build, inputs=files, **supplemental)


class Session:
    def __init__(self, job, log, guard):
        self.guard = guard
        self.log = log
        self.process = None
        with log.open("xb") as err:
            self.process = subprocess.Popen([sys.executable, "-IB", str(WORKER), json.dumps(job)],
                                            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=err,
                                            bufsize=0, start_new_session=True, cwd=log.parent)

    def receive(self, timeout):
        deadline = time.monotonic() + timeout
        output = bytearray()
        fd = self.process.stdout.fileno()
        while not output.endswith(b"\n"):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("worker RPC deadline")
            if not select.select([fd], [], [], min(0.25, remaining))[0]:
                self.guard.check()
                if self.log.stat().st_size > 8 * 1024**2:
                    raise ValueError("worker log exceeded limit")
                continue
            chunk = os.read(fd, 65536)
            if not chunk:
                raise RuntimeError(f"worker exited unexpectedly, see {self.log}")
            output.extend(chunk)
            if len(output) > 8 * 1024**2:
                raise ValueError("worker reply exceeded limit")
        if time.monotonic() > deadline:
            raise TimeoutError("worker RPC deadline")
        return strict_json(output)

    def call(self, case):
        request = (json.dumps(case) + "\n").encode()
        if self.process.stdin.write(request) != len(request):
            raise RuntimeError("short worker request")
        try:
            return self.receive(PROTOCOL["rpc_timeout_s"])
        except TimeoutError:
            self.close(force=True)
            return dict(status="timeout", error="external worker RPC deadline")

    def close(self, force=False):
        process = self.process
        if process is None:
            return
        self.process = None
        try:
            process.stdin.close()
            if not force and process.wait(timeout=5) != 0:
                raise RuntimeError(f"worker exited unsuccessfully, see {self.log}")
        finally:
            stop_process(process)
            process.stdout.close()
        if self.log.stat().st_size > 8 * 1024**2:
            raise ValueError("worker log exceeded limit")


def execute(root, output, packet, answers, guard, engine, *, control=None):
    folder = inputs.folder(root, control) if control else root / "inputs"
    records, sessions = [], []
    session = active = None
    try:
        with (output / "records.jsonl").open("x") as stream:
            for case in packet["cases"]:
                guard.check()
                profile = case["profile"], case["budget_mib"]
                if profile != active or session.process is None:
                    if session is not None:
                        session.close()
                    active = profile
                    job = dict(engine=engine, profile=profile[0], budget_mib=profile[1],
                               folder=str(folder), control=control)
                    session = Session(job, output / f"session-{len(sessions)}.log", guard)
                    setup = session.receive(25)
                    if Path(setup.pop("installed")).resolve() != Path(find_spec(engine.lower()).origin).resolve():
                        raise ValueError("child imported a different package")
                    sessions.append(dict(**setup, profile=profile[0], budget_mib=profile[1]))
                observation = session.call(case)
                status = summarize(case, answers, observation, engine)["status"]
                item = dict(case=case, observation=observation)
                records.append(item)
                print(json.dumps(item, separators=(",", ":"), allow_nan=False), file=stream, flush=True)
                print(len(records), *profile, case["case"], status, flush=True)
    finally:
        if session is not None:
            session.close()
    return sessions, records


def completed(output, packet, answers):
    finish = strict_json((output / "finished.json").read_bytes())
    for name in ("admission.json", "records.jsonl"):
        if digest(output / name) != finish["files"][name]:
            raise ValueError("modified replay receipt")
    seal = strict_json((output / "admission.json").read_bytes())
    inputs.check_seal(packet, seal)
    records = [strict_json(line) for line in (output / "records.jsonl").read_bytes().splitlines()]
    return replay(packet, answers, dict(**seal, **finish, records=records))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("root", type=Path)
    parser.add_argument("name")
    parser.add_argument("--engine", choices=ENGINES, default="ShardLoom")
    parser.add_argument("--revision", default=git("rev-parse", "HEAD"))
    parser.add_argument("--library-sha256")
    parser.add_argument("--cli-sha256")
    parser.add_argument("--format", choices=inputs.KINDS, help="Select a supplemental ShardLoom input")
    parser.add_argument("--manifest-sha256", help="Digest of the selected format's verified generation")
    parser.add_argument("--check", action="store_true", help="Verify inputs and binaries without executing queries")
    args = parser.parse_args()
    if not re.fullmatch("[a-z0-9][a-z0-9_-]*", args.name):
        parser.error("use a new local run name")
    root = args.root.absolute()
    packet = read(args.archive)
    output = root / "workers" / args.name
    with BenchmarkGuard(root, binary=Path(native.__file__), memory_gb=2) as guard:
        def state():
            return admission(root, packet, args.revision, args.library_sha256, args.cli_sha256,
                             args.engine, args.format, args.manifest_sha256)

        seal = state()
        guard.check()
        if args.check:
            print(json.dumps(seal["build"]))
            return
        answers = strict_json((root / "answers.json").read_bytes())
        if output.resolve() != output:
            raise ValueError("linked output directory")
        output.mkdir(parents=True)
        write_json(output / "admission.json", seal)
        sessions, records = execute(root, output, packet, answers, guard, args.engine, control=args.format)
        guard.check()
        if state() != seal:
            raise ValueError("inputs, source, binaries or environment changed during run")
        files = {name: digest(output / name) for name in ("admission.json", "records.jsonl")}
        finish = dict(sessions=sessions, samples=guard.samples, files=files, guard_failures=[])
        replay(packet, answers, dict(**seal, **finish, records=records))
        write_json(output / "finished.json", finish)
        completed(output, packet, answers)


if __name__ == "__main__":
    main()
