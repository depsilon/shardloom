# SPDX-License-Identifier: Apache-2.0
"""Process and caller CPU at the unchanged public replay clock boundaries."""

from __future__ import annotations

from contextlib import ExitStack
from importlib import import_module
import json
import os
from pathlib import Path
import sys
import time

HERE = Path(__file__).resolve().parent
TOP = Path(os.environ["SL_CPU_SOURCE"])
sys.path[:0] = [str(TOP / "scripts"), str(TOP / "benchmarks/traditional_analytics")]

from query_surface.arrow_comparison import worker as arrow
from query_surface.overall_workload import worker
from query_surface.overall_workload.answers import encode


class Clocks:
    """Sample all CPU threads and the caller at the same API calls as the replay."""

    def __init__(self):
        self.marks = []

    def perf_counter_ns(self):
        wall = time.perf_counter_ns()
        self.marks.append((wall, time.process_time_ns(), time.thread_time_ns()))
        return wall

    def span(self, start, end):
        wall, process, caller = (b - a for a, b in zip(self.marks[start], self.marks[end], strict=True))
        if min(wall, process, caller) < 0:
            raise ValueError("nonmonotone CPU clock")
        return dict(wall_ns=wall, process_ns=process, caller_ns=caller)

    def split(self, keys, total):
        if len(self.marks) != len(keys) + 1:
            raise ValueError("clock boundaries changed")
        pieces = {key: self.span(i, i + 1) for i, key in enumerate(keys)}
        pieces[total] = self.span(0, -1)
        return pieces


def register_control(engine, module, paths, budget, stack, control, clock, mode):
    """Only the CPU policy changes from the frozen registrations."""
    if engine == "ShardLoom":
        options = {"max_parallelism": 1} if mode == "one" else {}
        ctx = stack.enter_context(module.context(engine="auto", memory_bytes=budget * 1024**2, timeout=5, **options))
        created = clock.perf_counter_ns()
        read = getattr(ctx, worker.READERS[control][1])
        sources = {key: read(path) for key, path in paths.items()}
        return created, lambda _, sql: ctx.sql(sql, relations=sources)
    if engine == "Polars":
        if module.thread_pool_size() != int(os.environ["SL_CPU_AVAILABLE"]):
            raise ValueError("unexpected automatic Polars pool")
        ctx = module.SQLContext()
        created = clock.perf_counter_ns()
        for key, path in paths.items():
            ctx.register(key, module.scan_parquet(path))
        return created, lambda _, sql: ctx.execute(sql, eager=False)
    if engine == "DuckDB":
        db = module.connect(config={"memory_limit": f"{budget}MiB"})
        stack.callback(db.close)
        created = clock.perf_counter_ns()
        for key, path in paths.items():
            quoted = path.replace("'", "''")
            db.execute(f"CREATE VIEW {key} AS SELECT * FROM read_parquet('{quoted}')")
        return created, lambda _, sql: db.sql(sql)
    if engine == "DataFusion":
        runtime = module.RuntimeEnvBuilder().with_fair_spill_pool(budget * 1024**2)
        ctx = module.SessionContext(module.SessionConfig().with_repartition_file_scans(True), runtime)
        created = clock.perf_counter_ns()
        for key, path in paths.items():
            ctx.register_parquet(key, path)
        return created, lambda _, sql: ctx.sql(sql)
    raise ValueError("unknown benchmark engine")


def receive(job):
    engine, control = job["engine"], job["control"]
    mode = os.environ["SL_CPU_POLICY"]
    if mode not in ("one", "four", "auto") or ((control or mode == "one") and engine != "ShardLoom"):
        raise ValueError("unexpected diagnostic job")
    if mode == "auto":
        for key in ("POLARS_MAX_THREADS", "RAYON_NUM_THREADS"):
            os.environ.pop(key, None)
    if any(name in sys.modules for name in ("shardloom", "polars", "duckdb", "datafusion", "pyarrow")):
        raise ValueError("early import would invalidate setup CPU")
    extension = worker.READERS[control][0]
    paths = {name: str(Path(job["folder"]) / (table + extension))
             for name, table in worker.files(job["profile"]).items()}
    with ExitStack() as stack:
        # Override only the adapter's local time binding, never the process time module.
        setup = worker.time = Clocks()
        start = setup.perf_counter_ns()
        module = import_module(engine.lower())
        loaded = setup.perf_counter_ns()
        if mode == "four":
            created, declare = worker.register(engine, module, paths, job["budget_mib"], stack, control=control)
        else:
            created, declare = register_control(engine, module, paths, job["budget_mib"], stack, control, setup, mode)
        ready = setup.perf_counter_ns()
        cpu = setup.split(("import", "context", "registration"), "setup")
        print(json.dumps(dict(import_ns=loaded - start, context_ns=created - loaded,
                              registration_ns=ready - created, setup_ns=ready - start,
                              installed=module.__file__, cpu=cpu, mode=mode)), flush=True)
        for line in sys.stdin:
            request = json.loads(line)
            clock = arrow.time = Clocks()
            row = arrow.observe(engine, declare, request["case"], request["sql"], encode_answer=encode)
            split = engine in ("ShardLoom", "Polars")
            keys = ("declaration", "collect", "arrow_export") if split else ("declaration", "execution_to_arrow")
            cpu = clock.split(keys, "sql_to_arrow")
            if split:
                cpu["execution_to_arrow"] = clock.span(1, 3)
            if engine == "ShardLoom":
                keep = ("native_query_", "native_result_serialization_nanos", "execution_resource_",
                        "native_input_replay_", "native_input_parquet_parallel_", "native_input_join_build_",
                        "native_source_demand_formats", "native_source_demand_prepared_input_bytes_written",
                        "native_relational_", "local_primitive_native_io_join_work_json")
                row["fields"] = {k: v for k, v in row["fields"].items()
                                 if k.startswith(keep) or k.endswith(("fallback_attempted", "external_engine_invoked"))}
            print(json.dumps(dict(status="returned", mode=mode, cpu=cpu, **row),
                             allow_nan=False, separators=(",", ":")), flush=True)


if __name__ == "__main__":
    receive(json.loads(sys.argv[1]))
