# SPDX-License-Identifier: Apache-2.0
"""One isolated, registered context per engine, profile and memory policy."""

from __future__ import annotations

from contextlib import ExitStack
from importlib import import_module
import json
from pathlib import Path
import sys
import time

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parents[3] / "scripts"), str(HERE.parents[1])]

from query_surface.arrow_comparison.worker import observe
from query_surface.overall_workload.answers import encode
# Keep the isolated worker free of preparation and evidence imports.
# Those modules load the source client and would invalidate the import clock.
READERS = {None: (".parquet", "read_parquet"), "vortex": (".vortex", "read_vortex"),
           "orc": (".orc", "read_orc"), "ipc": (".ipc", "read_arrow_ipc")}


def files(profile):
    if profile == "tpch":
        return {k: k for k in ("customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier")}
    return {**{k: k for k in ("dim100", "dim10000", "dim100000", "dim1000000", "fan")}, "fact": profile}


def register(engine, module, paths, budget, stack, *, control=None):
    # Keep engine-specific registration outside the per-query clock.
    if control and engine != "ShardLoom":
        raise ValueError("a supplemental input requires ShardLoom")
    if engine == "ShardLoom":
        ctx = stack.enter_context(module.context(engine="auto", memory_bytes=budget * 1024**2,
                                                 max_parallelism=4, timeout=5))
        created = time.perf_counter_ns()
        read = getattr(ctx, READERS[control][1])
        sources = {key: read(path) for key, path in paths.items()}
        return created, lambda _, sql: ctx.sql(sql, relations=sources)
    if engine == "Polars":
        if module.thread_pool_size() != 4:
            raise ValueError("unexpected Polars worker count")
        ctx = module.SQLContext()
        created = time.perf_counter_ns()
        for key, path in paths.items():
            ctx.register(key, module.scan_parquet(path))
        return created, lambda _, sql: ctx.execute(sql, eager=False)
    if engine == "DuckDB":
        db = module.connect(config={"threads": 4, "memory_limit": f"{budget}MiB"})
        stack.callback(db.close)
        created = time.perf_counter_ns()
        for key, path in paths.items():
            quoted = path.replace("'", "''")
            db.execute(f"CREATE VIEW {key} AS SELECT * FROM read_parquet('{quoted}')")
        return created, lambda _, sql: db.sql(sql)
    if engine == "DataFusion":
        runtime = module.RuntimeEnvBuilder().with_fair_spill_pool(budget * 1024**2)
        config = module.SessionConfig().with_target_partitions(4).with_repartition_file_scans(True)
        ctx = module.SessionContext(config, runtime)
        created = time.perf_counter_ns()
        for key, path in paths.items():
            ctx.register_parquet(key, path)
        return created, lambda _, sql: ctx.sql(sql)
    raise ValueError("unknown benchmark engine")


def run(job):
    from query_surface.overall_workload.packet import ENGINES

    engine = job["engine"]
    if engine not in ENGINES:
        raise ValueError("unknown benchmark engine")
    control = job["control"]
    extension = READERS[control][0]
    paths = {name: str(Path(job["folder"]) / (table + extension))
             for name, table in files(job["profile"]).items()}
    with ExitStack() as stack:
        start = time.perf_counter_ns()
        module = import_module(engine.lower())
        loaded = time.perf_counter_ns()
        created, declare = register(engine, module, paths, job["budget_mib"], stack, control=control)
        ready = time.perf_counter_ns()
        print(json.dumps(dict(import_ns=loaded - start, context_ns=created - loaded,
                              registration_ns=ready - created, setup_ns=ready - start,
                              installed=module.__file__)), flush=True)
        for line in sys.stdin:
            request = json.loads(line)
            try:
                row = observe(engine, declare, request["case"], request["sql"], encode_answer=encode)
            except Exception as error:
                if engine == "ShardLoom":
                    if isinstance(error, module.ShardLoomCommandError):
                        fallback = error.envelope.fallback
                        if fallback.attempted or fallback.allowed or fallback.engine is not None:
                            raise ValueError("unsafe error envelope") from error
                    elif not isinstance(error, module.ShardLoomTimeoutError):
                        raise
                timeout = isinstance(error, TimeoutError) or "SL_TIMEOUT" in str(error)
                reply = dict(status="timeout" if timeout else "error", error=f"{type(error).__name__}: {error}"[:1500])
            else:
                if engine == "ShardLoom":
                    row["fields"] = {k: v for k, v in row["fields"].items()
                                     if k in ("native_source_demand_formats", "native_source_demand_prepared_input_bytes_written")
                                     or k.startswith(("native_query_", "native_result_serialization_nanos",
                                                      "execution_resource_observed_native_peak_reserved_bytes"))
                                     or k.endswith(("fallback_attempted", "external_engine_invoked"))}
                reply = dict(status="returned", **row)
            print(json.dumps(reply, separators=(",", ":"), allow_nan=False), flush=True)


if __name__ == "__main__":
    run(json.loads(sys.argv[1]))
