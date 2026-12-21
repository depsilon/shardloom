# SPDX-License-Identifier: Apache-2.0
"""Unscored diagnostic. Use the unchanged ranked-key-sweep wheel and clean source."""

from contextlib import ExitStack
import json
import os
from pathlib import Path
import shutil
import sys

import shardloom
import shardloom._native as native

ROOT = Path.cwd()
sys.path[:0] = [str(ROOT / "scripts"), str(ROOT / "benchmarks/traditional_analytics")]

from native_workflow_protocol import strict_json
from query_surface.arrow_comparison.fixture import MEMORY_GB, ROWS, contract, verify_answers
from query_surface.arrow_comparison.report import validate_native
from query_surface.arrow_comparison.run import state
from query_surface.arrow_comparison.worker import observe
from query_surface.datasets import file_hash
from query_surface.evidence import identity
from query_surface.run import BenchmarkGuard, supervise, write_json

NATIVE = "4b9f03e8c9080a957863ec5d3ea2001c81b8ce3cd9c8137ad215500d0c3b9873"
REVISION = "919cb5e281f6465fbb7f8a8ab25d88a0e5563784"
SCRIPT = Path(__file__).resolve()
WIDTHS = (50_000, 250_000)
# Every primer differs from its target. Both arms run exactly the same primer.
PAIRS = {
    "string_filter": "string_distinct",
    "low_group": "scan_sum",
    "inner_join": "high_group",
    "top_k": "string_distinct",
    "broad_filter": "low_group",
    "string_distinct": "top_k",
}
FIELDS = (
    "native_query_execution_nanos", "native_source_demand_data_read_bytes",
    "native_source_demand_data_read_requests", "native_source_demand_row_groups_read",
    "native_source_demand_rows_decoded", "native_source_coverage_field_rows",
    "native_source_coverage_regions", "native_source_coverage_retained_bytes",
    "native_input_columnar_buffer_bytes_copied", "native_input_batches",
    "native_input_parquet_key_filter_rows_decoded", "native_input_parquet_payload_rows_decoded",
    "native_relational_source_workers", "native_relational_operator_workers",
)


def require(test, context):
    if not test:
        raise ValueError(context)


def read(path):
    return strict_json(path.read_bytes())


def snapshot(cmp):
    prior = read(cmp / "ranked-key-sweep" / "admission.json")
    seal = state(cmp, ("ShardLoom",), NATIVE)
    require(seal["program"] == REVISION, "expected clean, documentation-only child")
    for field in ("contract", "cases", "system", "cpu", "architecture", "affinity", "python",
                  "env", "worker_sha256", "threads", "memory_gb", "distributions", "library"):
        require(seal[field] == prior[field], field)
    return {"study": file_hash(SCRIPT), "state": seal}


def layouts(cmp, out, make=False):
    import pyarrow.parquet as pq

    result = {}
    for n in ROWS:
        original = cmp / str(n)
        fact = original / "fact.parquet"
        data = pq.read_table(fact, use_threads=False).combine_chunks()
        for width in WIDTHS:
            name = f"{n}-{width}"
            folder = out / name
            target = folder / "fact.parquet"
            twin = folder / "copy.parquet"
            if make:
                folder.mkdir()
                pq.write_table(data, target, row_group_size=width, compression="zstd")
                shutil.copyfile(target, twin)
            require(not os.path.samefile(target, twin) and file_hash(target) == file_hash(twin), name)
            if width == n // 20:
                require(file_hash(target) == file_hash(fact), "original layout must reproduce byte for byte")
            file = pq.ParquetFile(target)
            require(file.metadata.num_row_groups == n // width, name)
            for i in range(n // width):
                require(file.metadata.row_group(i).num_rows == width, name)
                require(data.slice(i * width, width).equals(file.read_row_group(i, use_threads=False)), name)
            result[name] = {"target": identity(target), "copy": identity(twin),
                            "dim": identity(original / "dim.parquet"), "groups": n // width}
        del data
    return result


def cases():
    # Alternate treatment order. Each pair starts in two fresh processes.
    for i, target in enumerate(PAIRS):
        for j, n in enumerate(ROWS if i % 2 == 0 else ROWS[::-1]):
            for k, width in enumerate(WIDTHS if (i + j) % 2 == 0 else WIDTHS[::-1]):
                for same in ((False, True) if (i + j + k) % 2 == 0 else (True, False)):
                    yield {"target": target, "primer": PAIRS[target], "rows": n, "width": width,
                           "same_file": same, "layout": f"{n}-{width}"}


def verify(row, name, n, expected):
    require((row["engine"], row["query"], row["rows"]) == ("ShardLoom", name, n), name)
    require(row["answer"] == expected[name] and row["schema"], name)
    require(row["declaration_ns"] + row["collect_ns"] + row["arrow_export_ns"] == row["sql_to_arrow_ns"],
            "unreconciled clocks")
    validate_native(row)
    return {key: int(row["fields"][key]) for key in FIELDS}


def worker(job):
    import pyarrow

    require(pyarrow.__version__ == contract()["versions"]["pyarrow"], "pyarrow version")
    require(file_hash(Path(native.__file__)) == NATIVE, "wrong wheel")
    n = job["rows"]
    expected = verify_answers(n, job["answers"])
    paths = job["paths"]
    with ExitStack() as stack:
        ctx = stack.enter_context(shardloom.context(engine="auto", memory_gb=MEMORY_GB, max_parallelism=4))
        dim = ctx.read_parquet(paths["dim"]["path"])
        first = "target" if job["same_file"] else "copy"
        for name, file in ((job["primer"], first), (job["target"], "target")):
            # Recreate both declarations and file handles, even in the same-file cell.
            sources = {"fact": ctx.read_parquet(paths[file]["path"]), "dim": dim}

            def declare(_, sql):
                return ctx.sql(sql, relations=sources)

            row = {"query": name, "rows": n, "engine": "ShardLoom"}
            row.update(observe("ShardLoom", declare, name, contract()["sql"][name]))
            verify(row, name, n, expected)
            print(json.dumps(row, allow_nan=False, separators=(",", ":")), flush=True)


def check(cmp, out, prepare=False):
    seal = snapshot(cmp)
    require(len(set(tuple(c.items()) for c in cases())) == len(PAIRS) * 8, "cell count")
    seal["files"] = layouts(cmp, out, make=prepare)
    if prepare:
        write_json(out / "manifest.json", seal)
    else:
        require(seal == read(out / "manifest.json"), "study inputs or wheel changed")
    return seal


def execute(cmp, out, guard):
    manifest = check(cmp, out)
    logs = out / "logs"
    logs.mkdir()
    results = []
    for index, cell in enumerate(cases()):
        guard.check()
        name = cell["layout"]
        n = cell["rows"]
        job = {**cell, "paths": manifest["files"][name],
               "answers": manifest["state"]["cases"][str(n)]["answers"]}
        prefix = logs / f"pair-{index:02}"
        job_path = prefix.with_suffix(".job.json")
        write_json(job_path, job)
        receipt = supervise([sys.executable, "-IB", str(SCRIPT), "worker", str(job_path)],
                            prefix, 180, guard, job_sha256=file_hash(job_path))
        require(receipt["returncode"] == 0 and not receipt["guard_failures"], prefix.name)
        stdout = Path(receipt["stdout"])
        require(file_hash(stdout) == receipt["stdout_sha256"], prefix.name)
        rows = [strict_json(line) for line in stdout.read_bytes().splitlines()]
        expected = verify_answers(n, job["answers"])
        primer, probe = [verify(row, q, n, expected)
                         for row, q in zip(rows, (cell["primer"], cell["target"]), strict=True)]
        require(primer["native_source_coverage_field_rows"] == 0, prefix.name)
        if not cell["same_file"]:
            require(probe["native_source_coverage_field_rows"] == 0, prefix.name)
        results.append({**cell, "primer_fields": primer, "fields": probe,
                        "job": receipt["job_sha256"], "output": receipt["stdout_sha256"],
                        "answers": [r["answer"]["sha256"] for r in rows],
                        "receipt": file_hash(prefix.with_suffix(".receipt.json"))})
    guard.check()
    require(check(cmp, out) == manifest, "end seal")
    write_json(out / "observations.json", {
        "unscored": True, "program": REVISION, "wheel": NATIVE,
        "script": file_hash(SCRIPT), "manifest": file_hash(out / "manifest.json"),
        "files": {k: v["target"]["sha256"] for k, v in manifest["files"].items()},
        "results": results,
    })
    write_json(out / "finished.json", {"samples": guard.samples,
                                       "sha256": file_hash(out / "observations.json")})
    print(f"{2 * len(results)} answers checked across {len(results)} paired cells")


if __name__ == "__main__":
    if sys.argv[1] == "worker":
        worker(read(Path(sys.argv[2])))
    else:
        mode, source, dest = sys.argv[1:]
        require(mode in {"prepare", "run"}, mode)
        directory = Path(dest).resolve()
        with BenchmarkGuard(directory, binary=Path(native.__file__), memory_gb=MEMORY_GB) as monitor:
            if mode == "prepare":
                check(Path(source), directory, prepare=True)
                monitor.check()
                print("Four layouts and all twin files verified. No queries executed.")
            else:
                execute(Path(source), directory, monitor)
